package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

type LSM struct {
	mu      sync.RWMutex
	dataDir string
	active  *Memtable
	frozen  *Memtable
	// sstables newest-first (manifest order).
	sstables []*SSTable
	wal      *WAL
	man      *manifest
	cache    *blockCache

	maxMemtableSize  int
	compactThreshold int
	disableSync      bool
	snapshots        map[uint64]int
	metrics          Metrics
	closed           bool
}

type Config struct {
	DataDir          string
	MaxMemtableSize  int
	CompactThreshold int
	DisableSync      bool // bench only: WAL appends skip fsync (not durable)
	BlockCacheBytes  int  // 0 = default 8MiB, negative = disabled
}

func DefaultConfig(dataDir string) Config {
	return Config{DataDir: dataDir, MaxMemtableSize: 4 * 1024 * 1024, CompactThreshold: 4}
}

func NewLSM(config Config) (*LSM, error) {
	if config.MaxMemtableSize <= 0 {
		config.MaxMemtableSize = 4 * 1024 * 1024
	}
	if config.CompactThreshold <= 0 {
		config.CompactThreshold = 4
	}
	if err := os.MkdirAll(config.DataDir, 0755); err != nil {
		return nil, err
	}
	cacheBytes := config.BlockCacheBytes
	if cacheBytes == 0 {
		cacheBytes = 8 * 1024 * 1024
	}
	l := &LSM{dataDir: config.DataDir, active: NewMemtable(),
		maxMemtableSize: config.MaxMemtableSize, compactThreshold: config.CompactThreshold,
		disableSync: config.DisableSync, snapshots: map[uint64]int{},
		cache: newBlockCache(cacheBytes)}

	man, exists, err := loadManifest(config.DataDir)
	if err != nil {
		return nil, err
	}
	if !exists {
		// Legacy dir: adopt .sst files newest-first by descending file id.
		names, _ := filepath.Glob(filepath.Join(config.DataDir, "*.sst"))
		sort.Sort(sort.Reverse(sort.StringSlice(names)))
		man = &manifest{Version: 2, NextSeq: 1, NextFileID: findNextSSTableID(config.DataDir)}
		for _, n := range names {
			man.SSTables = append(man.SSTables, filepath.Base(n))
		}
	}
	l.man = man
	live := map[string]bool{}
	for _, name := range man.SSTables {
		live[name] = true
		sst, err := OpenSSTable(filepath.Join(config.DataDir, name))
		if err != nil {
			return nil, fmt.Errorf("manifest SSTable %s unreadable: %w", name, err)
		}
		sst.cache = l.cache
		l.sstables = append(l.sstables, sst)
		entries, err := sst.ScanAll()
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.Timestamp >= man.NextSeq {
				man.NextSeq = e.Timestamp + 1
			}
			if e.Timestamp > man.FlushedSeq {
				man.FlushedSeq = e.Timestamp
			}
		}
	}
	// Clean orphans: .sst/.tmp not in manifest (crash before publish).
	if dirEntries, err := os.ReadDir(config.DataDir); err == nil {
		for _, de := range dirEntries {
			n := de.Name()
			if (strings.HasSuffix(n, ".sst") && !live[n]) || strings.HasSuffix(n, ".tmp") {
				os.Remove(filepath.Join(config.DataDir, n))
			}
		}
	}

	wal, err := OpenWAL(filepath.Join(config.DataDir, "wal.log"))
	if err != nil {
		return nil, err
	}
	wal.sync = !config.DisableSync
	l.wal = wal
	batches, validBytes, err := wal.ReplayBatches()
	if err != nil {
		wal.Close()
		return nil, err
	}
	if st, _ := wal.Size(); st > validBytes {
		if err := wal.TruncateTo(validBytes); err != nil { // torn tail
			wal.Close()
			return nil, err
		}
	}
	for _, b := range batches {
		if b.Seq >= man.NextSeq {
			man.NextSeq = b.Seq + 1
		}
		if b.Seq <= man.FlushedSeq {
			continue // already in an SSTable; replay is idempotent
		}
		for _, op := range b.Ops {
			l.active.PutEntry(op)
		}
	}
	if err := man.save(config.DataDir); err != nil {
		wal.Close()
		return nil, err
	}
	return l, nil
}

func (l *LSM) Put(key string, value []byte) error {
	b := &Batch{}
	b.Put(key, value)
	l.mu.Lock()
	l.metrics.Puts++
	l.mu.Unlock()
	return l.WriteBatch(b)
}
func (l *LSM) Delete(key string) error {
	b := &Batch{}
	b.Delete(key)
	l.mu.Lock()
	l.metrics.Deletes++
	l.mu.Unlock()
	return l.WriteBatch(b)
}

// WriteBatch commits all ops at one seq, one CRC WAL frame, all-or-none.
func (l *LSM) WriteBatch(b *Batch) error {
	if b == nil || len(b.ops) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return fmt.Errorf("LSM engine is closed")
	}
	seq := l.man.NextSeq
	l.man.NextSeq++
	ops := make([]Entry, len(b.ops))
	for i, op := range b.ops {
		op.Timestamp = seq
		op.Ordinal = uint32(i)
		ops[i] = op
	}
	if err := l.wal.AppendBatch(seq, ops); err != nil {
		return fmt.Errorf("WAL append: %w", err)
	}
	l.metrics.Batches++
	if !l.disableSync {
		l.metrics.WALSyncs++
	}
	for _, op := range ops {
		l.active.PutEntry(op)
	}
	return l.maybeFlushLocked()
}

func (l *LSM) Snapshot() *Snapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	seq := l.man.NextSeq - 1
	l.snapshots[seq]++
	return &Snapshot{lsm: l, Seq: seq}
}
func (l *LSM) releaseSnapshot(seq uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.snapshots[seq] <= 1 {
		delete(l.snapshots, seq)
	} else {
		l.snapshots[seq]--
	}
}
func (l *LSM) oldestSnapshotLocked() (uint64, bool) {
	var min uint64
	found := false
	for s := range l.snapshots {
		if !found || s < min {
			min, found = s, true
		}
	}
	return min, found
}

func (l *LSM) Get(key string) ([]byte, bool) { return l.getAt(key, ^uint64(0)) }
func (l *LSM) getAt(key string, seq uint64) ([]byte, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, false
	}
	// Collect candidate per source, pick highest (seq, ordinal) <= seq.
	// Source order alone is not trusted.
	var best Entry
	found := false
	consider := func(e Entry, ok bool) {
		if ok && (!found || e.Timestamp > best.Timestamp ||
			(e.Timestamp == best.Timestamp && e.Ordinal > best.Ordinal)) {
			best, found = e, true
		}
	}
	consider(l.active.GetAt(key, seq))
	if l.frozen != nil {
		consider(l.frozen.GetAt(key, seq))
	}
	for _, sst := range l.sstables {
		consider(sst.GetAt(key, seq))
	}
	if !found || best.Deleted {
		return nil, false
	}
	return append([]byte(nil), best.Value...), true
}

func (l *LSM) Scan(startKey, endKey string) ([]Entry, error) {
	return l.scanAt(startKey, endKey, ^uint64(0))
}
func (l *LSM) scanAt(startKey, endKey string, seq uint64) ([]Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, fmt.Errorf("LSM engine is closed")
	}
	var all []Entry
	all = append(all, l.active.RangeScan(startKey, endKey)...)
	if l.frozen != nil {
		all = append(all, l.frozen.RangeScan(startKey, endKey)...)
	}
	for _, sst := range l.sstables {
		entries, err := sst.Scan(startKey, endKey)
		if err != nil {
			return nil, err
		}
		all = append(all, entries...)
	}
	sort.Slice(all, func(i, j int) bool { return lessEntry(all[i], all[j]) })
	var result []Entry
	for i := 0; i < len(all); {
		key := all[i].Key
		// first version of key with seq <= snapshot seq is visible
		for i < len(all) && all[i].Key == key {
			if all[i].Timestamp <= seq {
				if !all[i].Deleted {
					result = append(result, all[i])
				}
				break
			}
			i++
		}
		for i < len(all) && all[i].Key == key {
			i++
		}
	}
	return result, nil
}

func (l *LSM) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	if l.active.Count() > 0 {
		l.active.Freeze()
		l.frozen = l.active
		l.active = NewMemtable()
		if err := l.flushLocked(); err != nil {
			return err
		}
	}
	// WAL reclaim only when everything in it is flushed.
	if l.man.FlushedSeq >= l.man.NextSeq-1 {
		if err := l.wal.Truncate(); err != nil {
			return err
		}
	}
	for _, sst := range l.sstables {
		sst.Close()
	}
	l.closed = true
	return l.wal.Close()
}

// CrashClose simulates a crash: no flush, no WAL truncate. Test helper.
func (l *LSM) CrashClose() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, sst := range l.sstables {
		sst.Close()
	}
	l.wal.file.Close()
	l.closed = true
}

func (l *LSM) Stats() map[string]interface{} {
	l.mu.RLock()
	defer l.mu.RUnlock()
	frozen := 0
	if l.frozen != nil {
		frozen = l.frozen.Count()
	}
	return map[string]interface{}{
		"active_memtable_entries": l.active.Count(),
		"active_memtable_size":    l.active.Size(),
		"frozen_memtable_entries": frozen,
		"sstable_count":           len(l.sstables),
		"total_sstable_entries":   l.totalSSTableEntries(),
		"last_seq":                l.man.NextSeq - 1,
		"flushed_seq":             l.man.FlushedSeq,
	}
}
func (l *LSM) Metrics() Metrics {
	l.mu.RLock()
	defer l.mu.RUnlock()
	m := l.metrics
	m.ActiveSnapshots = 0
	for _, c := range l.snapshots {
		m.ActiveSnapshots += c
	}
	m.LastSeq = l.man.NextSeq - 1
	m.FlushedSeq = l.man.FlushedSeq
	m.SSTableCount = len(l.sstables)
	if l.cache != nil {
		l.cache.mu.Lock()
		m.CacheHits, m.CacheMisses = l.cache.hits, l.cache.misses
		l.cache.mu.Unlock()
	}
	return m
}

func (l *LSM) maybeFlushLocked() error {
	if l.active.Size() >= l.maxMemtableSize && l.active.Freeze() {
		l.frozen = l.active
		l.active = NewMemtable()
		if err := l.flushLocked(); err != nil {
			return err
		}
	}
	if len(l.sstables) >= l.compactThreshold {
		return l.compactLocked()
	}
	return nil
}

// publishSST writes tmp, syncs, renames, syncs dir. Caller updates manifest.
func (l *LSM) publishSST(entries []Entry) (string, error) {
	id := l.man.NextFileID
	l.man.NextFileID++
	name := fmt.Sprintf("sst-%06d.sst", id)
	tmp := filepath.Join(l.dataDir, name+".tmp")
	if err := WriteSSTable(tmp, entries); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, filepath.Join(l.dataDir, name)); err != nil {
		return "", err
	}
	if err := syncDir(l.dataDir); err != nil {
		return "", err
	}
	return name, nil
}

func (l *LSM) flushLocked() error {
	if l.frozen == nil || l.frozen.Count() == 0 {
		l.frozen = nil
		return nil
	}
	entries := l.frozen.AllEntries()
	name, err := l.publishSST(entries)
	if err != nil {
		return err
	}
	sst, err := OpenSSTable(filepath.Join(l.dataDir, name))
	if err != nil {
		return err
	}
	sst.cache = l.cache
	l.sstables = append([]*SSTable{sst}, l.sstables...)
	l.man.SSTables = append([]string{name}, l.man.SSTables...)
	for _, e := range entries {
		if e.Timestamp > l.man.FlushedSeq {
			l.man.FlushedSeq = e.Timestamp
		}
	}
	if err := l.man.save(l.dataDir); err != nil {
		return err
	}
	l.frozen = nil
	l.metrics.Flushes++
	// Reclaim WAL only if no unflushed batch remains in it.
	if l.man.FlushedSeq >= l.man.NextSeq-1 {
		return l.wal.Truncate()
	}
	return nil
}

func (l *LSM) compactLocked() error {
	if len(l.sstables) < 2 {
		return nil
	}
	var all []Entry
	var bytesIn uint64
	for _, sst := range l.sstables {
		entries, err := sst.ScanAll()
		if err != nil {
			return err
		}
		all = append(all, entries...)
		if st, err := os.Stat(sst.path); err == nil {
			bytesIn += uint64(st.Size())
		}
	}
	oldest, hasSnap := l.oldestSnapshotLocked()
	kept := retainVersions(all, oldest, hasSnap)
	oldNames := append([]string(nil), l.man.SSTables...)
	oldSSTs := l.sstables
	var newName string
	var newSST *SSTable
	if len(kept) > 0 {
		name, err := l.publishSST(kept)
		if err != nil {
			return err
		}
		newName = name
		sst, err := OpenSSTable(filepath.Join(l.dataDir, name))
		if err != nil {
			return err
		}
		sst.cache = l.cache
		newSST = sst
	}
	// Manifest publish before deleting inputs.
	if newName != "" {
		l.man.SSTables = []string{newName}
		l.sstables = []*SSTable{newSST}
	} else {
		l.man.SSTables = nil
		l.sstables = nil
	}
	if err := l.man.save(l.dataDir); err != nil {
		return err
	}
	for _, sst := range oldSSTs {
		sst.Close()
	}
	for _, n := range oldNames {
		os.Remove(filepath.Join(l.dataDir, n))
	}
	syncDir(l.dataDir)
	l.metrics.Compactions++
	l.metrics.CompactionBytesIn += bytesIn
	if newName != "" {
		if st, err := os.Stat(filepath.Join(l.dataDir, newName)); err == nil {
			l.metrics.CompactionBytesOut += uint64(st.Size())
		}
	}
	return nil
}

// CompactNow forces compaction (tests/bench).
func (l *LSM) CompactNow() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.compactLocked()
}

// retainVersions: keep all versions > oldest snapshot, plus newest <= it.
// Without snapshots keep newest per key, dropping tombstones (bottommost:
// compaction here merges every SSTable).
func retainVersions(all []Entry, oldest uint64, hasSnap bool) []Entry {
	sort.Slice(all, func(i, j int) bool { return lessEntry(all[i], all[j]) })
	var kept []Entry
	for i := 0; i < len(all); {
		key := all[i].Key
		keptBelow := false
		for i < len(all) && all[i].Key == key {
			e := all[i]
			i++
			if hasSnap && e.Timestamp > oldest {
				kept = append(kept, e)
				continue
			}
			if keptBelow {
				continue
			}
			keptBelow = true
			if hasSnap || !e.Deleted {
				kept = append(kept, e)
			}
		}
	}
	return kept
}

func (l *LSM) totalSSTableEntries() uint64 {
	var total uint64
	for _, sst := range l.sstables {
		total += sst.NumEntries()
	}
	return total
}

func findNextSSTableID(dataDir string) uint64 {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return 1
	}
	var maxID uint64
	for _, entry := range entries {
		var id uint64
		if n, _ := fmt.Sscanf(entry.Name(), "sst-%d.sst", &id); n == 1 && id > maxID {
			maxID = id
		} else if n, _ := fmt.Sscanf(entry.Name(), "compact-%d.sst", &id); n == 1 && id > maxID {
			maxID = id
		}
	}
	return maxID + 1
}

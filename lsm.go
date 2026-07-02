package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

type LSM struct {
	mu sync.RWMutex

	dataDir  string
	active   *Memtable
	frozen   *Memtable
	sstables []*SSTable
	wal      *WAL

	compactor     *Compactor
	flushCount    uint64

	maxMemtableSize  int
	compactThreshold int

	closed bool
}

type Config struct {
	DataDir          string
	MaxMemtableSize  int
	CompactThreshold int
}

func DefaultConfig(dataDir string) Config {
	return Config{DataDir: dataDir, MaxMemtableSize: 4 * 1024 * 1024, CompactThreshold: 4}
}

func NewLSM(config Config) (*LSM, error) {
	if err := os.MkdirAll(config.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("creating data dir: %w", err)
	}

	walPath := filepath.Join(config.DataDir, "wal.log")
	wal, err := OpenWAL(walPath)
	if err != nil {
		return nil, fmt.Errorf("opening WAL: %w", err)
	}

	active := NewMemtable()

	walEntries, err := wal.Replay()
	if err != nil {
		wal.Close()
		return nil, fmt.Errorf("replaying WAL: %w", err)
	}
	if len(walEntries) > 0 {
		fmt.Printf("LSM: Recovered %d entries from WAL\n", len(walEntries))
		for _, entry := range walEntries {
			if entry.Deleted {
				active.Delete(entry.Key, entry.Timestamp)
			} else {
				active.Put(entry.Key, entry.Value, entry.Timestamp)
			}
		}
	}

	sstables, err := loadSSTables(config.DataDir)
	if err != nil {
		wal.Close()
		return nil, fmt.Errorf("loading SSTables: %w", err)
	}
	flushCount := findNextSSTableID(config.DataDir)

	return &LSM{
		dataDir:          config.DataDir,
		active:           active,
		sstables:         sstables,
		wal:              wal,
		compactor:        NewCompactor(config.DataDir),
		flushCount:       flushCount,
		maxMemtableSize:  config.MaxMemtableSize,
		compactThreshold: config.CompactThreshold,
	}, nil
}

func (l *LSM) Put(key string, value []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return fmt.Errorf("LSM engine is closed")
	}

	ts := l.nextTimestamp()
	entry := Entry{Key: key, Value: value, Timestamp: ts}
	if err := l.wal.Append(entry); err != nil {
		return fmt.Errorf("WAL append: %w", err)
	}
	l.active.Put(key, value, ts)
	return l.maybeFlush()
}

func (l *LSM) Get(key string) ([]byte, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, false
	}

	if entry, ok := l.active.Get(key); ok {
		if entry.Deleted {
			return nil, false
		}
		return entry.Value, true
	}
	if l.frozen != nil {
		if entry, ok := l.frozen.Get(key); ok {
			if entry.Deleted {
				return nil, false
			}
			return entry.Value, true
		}
	}
	for _, sst := range l.sstables {
		if entry, ok := sst.Get(key); ok {
			if entry.Deleted {
				return nil, false
			}
			return entry.Value, true
		}
	}
	return nil, false
}

func (l *LSM) Delete(key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return fmt.Errorf("LSM engine is closed")
	}

	ts := l.nextTimestamp()
	entry := Entry{Key: key, Timestamp: ts, Deleted: true}
	if err := l.wal.Append(entry); err != nil {
		return fmt.Errorf("WAL append: %w", err)
	}
	l.active.Delete(key, ts)
	return l.maybeFlush()
}

func (l *LSM) Scan(startKey, endKey string) ([]Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, fmt.Errorf("LSM engine is closed")
	}

	var allEntries []Entry
	allEntries = append(allEntries, l.active.RangeScan(startKey, endKey)...)
	if l.frozen != nil {
		allEntries = append(allEntries, l.frozen.RangeScan(startKey, endKey)...)
	}
	for _, sst := range l.sstables {
		entries, err := sst.Scan(startKey, endKey)
		if err != nil {
			return nil, fmt.Errorf("SSTable scan: %w", err)
		}
		allEntries = append(allEntries, entries...)
	}

	sort.Slice(allEntries, func(i, j int) bool {
		if allEntries[i].Key != allEntries[j].Key {
			return allEntries[i].Key < allEntries[j].Key
		}
		return allEntries[i].Timestamp > allEntries[j].Timestamp
	})

	result := make([]Entry, 0, len(allEntries))
	for i := 0; i < len(allEntries); i++ {
		if allEntries[i].Deleted {
			for i+1 < len(allEntries) && allEntries[i+1].Key == allEntries[i].Key {
				i++
			}
			continue
		}
		result = append(result, allEntries[i])
		for i+1 < len(allEntries) && allEntries[i+1].Key == allEntries[i].Key {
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
		if err := l.flushMemtable(); err != nil {
			return fmt.Errorf("final flush: %w", err)
		}
	}
	if err := l.wal.Truncate(); err != nil {
		return fmt.Errorf("truncating WAL: %w", err)
	}
	for _, sst := range l.sstables {
		sst.Close()
	}
	l.wal.Close()
	l.closed = true
	return nil
}

func (l *LSM) Stats() map[string]interface{} {
	l.mu.RLock()
	defer l.mu.RUnlock()
	activeCount := l.active.Count()
	frozenCount := 0
	if l.frozen != nil {
		frozenCount = l.frozen.Count()
	}
	return map[string]interface{}{
		"active_memtable_entries": activeCount,
		"active_memtable_size":    l.active.Size(),
		"frozen_memtable_entries": frozenCount,
		"sstable_count":           len(l.sstables),
		"total_sstable_entries":   l.totalSSTableEntries(),
	}
}

func (l *LSM) maybeFlush() error {
	if l.active.Size() >= l.maxMemtableSize {
		if l.active.Freeze() {
			l.frozen = l.active
			l.active = NewMemtable()
		}
		if l.frozen != nil {
			if err := l.flushMemtable(); err != nil {
				return err
			}
		}
	}
	if len(l.sstables) >= l.compactThreshold {
		return l.maybeCompact()
	}
	return nil
}

func (l *LSM) flushMemtable() error {
	if l.frozen == nil || l.frozen.Count() == 0 {
		return nil
	}
	sstPath := filepath.Join(l.dataDir, fmt.Sprintf("sst-%06d.sst", l.flushCount))
	l.flushCount++
	entries := l.frozen.AllEntries()
	if err := WriteSSTable(sstPath, entries); err != nil {
		return fmt.Errorf("writing SSTable: %w", err)
	}
	sst, err := OpenSSTable(sstPath)
	if err != nil {
		return fmt.Errorf("opening flushed SSTable: %w", err)
	}
	l.sstables = append([]*SSTable{sst}, l.sstables...)
	l.frozen = nil
	if err := l.wal.Truncate(); err != nil {
		return fmt.Errorf("truncating WAL after flush: %w", err)
	}
	return nil
}

func (l *LSM) maybeCompact() error {
	if len(l.sstables) < l.compactThreshold {
		return nil
	}
	var paths []string
	for _, sst := range l.sstables {
		paths = append(paths, sst.file.Name())
	}
	for _, sst := range l.sstables {
		sst.Close()
	}
	l.sstables = nil

	outputPath, numEntries, err := l.compactor.CompactAllLevels(paths, l.flushCount)
	if err != nil {
		return fmt.Errorf("compaction: %w", err)
	}
	l.flushCount++
	if numEntries > 0 {
		sst, err := OpenSSTable(outputPath)
		if err != nil {
			return fmt.Errorf("opening compacted SSTable: %w", err)
		}
		l.sstables = []*SSTable{sst}
	}
	return nil
}

func (l *LSM) nextTimestamp() uint64 {
	l.flushCount++
	return l.flushCount
}

func (l *LSM) totalSSTableEntries() uint64 {
	var total uint64
	for _, sst := range l.sstables {
		total += sst.NumEntries()
	}
	return total
}

func loadSSTables(dataDir string) ([]*SSTable, error) {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var sstables []*SSTable
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(entry.Name()) == ".sst" {
			path := filepath.Join(dataDir, entry.Name())
			sst, err := OpenSSTable(path)
			if err != nil {
				fmt.Printf("Warning: skipping corrupt SSTable %s: %v\n", path, err)
				continue
			}
			sstables = append(sstables, sst)
		}
	}
	sort.Slice(sstables, func(i, j int) bool {
		return sstables[i].file.Name() < sstables[j].file.Name()
	})
	return sstables, nil
}

func findNextSSTableID(dataDir string) uint64 {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return 1
	}
	var maxID uint64
	for _, entry := range entries {
		name := entry.Name()
		var id uint64
		if n, _ := fmt.Sscanf(name, "sst-%d.sst", &id); n == 1 {
			if id > maxID {
				maxID = id
			}
		} else if n, _ := fmt.Sscanf(name, "compact-%d.sst", &id); n == 1 {
			if id > maxID {
				maxID = id
			}
		}
	}
	return maxID + 1
}

package main

import (
	"container/list"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Manifest is the authoritative live set. Publish order for a new SSTable:
// write tmp -> fsync file -> rename -> fsync dir -> manifest tmp+fsync+rename
// -> fsync dir -> only then delete replaced files / reclaim WAL.
// A crash before manifest publish leaves an orphan (cleaned on open);
// a crash after leaves inputs as orphans. Either way live set is consistent.
type manifest struct {
	Version    int      `json:"version"`
	NextSeq    uint64   `json:"next_seq"`
	NextFileID uint64   `json:"next_file_id"`
	FlushedSeq uint64   `json:"flushed_seq"` // WAL batches <= this are in SSTables
	SSTables   []string `json:"sstables"`    // newest first
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (m *manifest) save(dir string) error {
	data, err := json.MarshalIndent(m, "", " ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, "MANIFEST.tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, "MANIFEST")); err != nil {
		return err
	}
	return syncDir(dir)
}

func loadManifest(dir string) (*manifest, bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, "MANIFEST"))
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, false, fmt.Errorf("corrupt MANIFEST: %w", err)
	}
	return &m, true, nil
}

// --- Atomic write batch ---
type Batch struct{ ops []Entry }

func (b *Batch) Put(key string, value []byte) {
	b.ops = append(b.ops, Entry{Key: key, Value: append([]byte(nil), value...)})
}
func (b *Batch) Delete(key string) { b.ops = append(b.ops, Entry{Key: key, Deleted: true}) }
func (b *Batch) Len() int          { return len(b.ops) }

// --- Snapshot (MVCC read view at a commit seq) ---
type Snapshot struct {
	lsm *LSM
	Seq uint64
}

func (s *Snapshot) Get(key string) ([]byte, bool) { return s.lsm.getAt(key, s.Seq) }
func (s *Snapshot) Scan(start, end string) ([]Entry, error) {
	return s.lsm.scanAt(start, end, s.Seq)
}
func (s *Snapshot) Release() { s.lsm.releaseSnapshot(s.Seq) }

// --- Metrics ---
type Metrics struct {
	Puts, Deletes, Batches, Gets, Scans   uint64
	Flushes, Compactions, WALSyncs        uint64
	CacheHits, CacheMisses                uint64
	ActiveSnapshots                       int
	LastSeq, FlushedSeq                   uint64
	SSTableCount                          int
	CompactionBytesIn, CompactionBytesOut uint64
}

// --- Bounded LRU block cache (SSTable data ranges) ---
type cacheItem struct {
	key  string
	data []byte
}
type blockCache struct {
	mu       sync.Mutex
	capBytes int
	used     int
	ll       *list.List
	items    map[string]*list.Element
	hits     uint64
	misses   uint64
}

func newBlockCache(capBytes int) *blockCache {
	if capBytes <= 0 {
		return nil
	}
	return &blockCache{capBytes: capBytes, ll: list.New(), items: map[string]*list.Element{}}
}
func (c *blockCache) get(path string, off, length uint64) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := fmt.Sprintf("%s:%d:%d", path, off, length)
	if el, ok := c.items[k]; ok {
		c.ll.MoveToFront(el)
		c.hits++
		return el.Value.(*cacheItem).data, true
	}
	c.misses++
	return nil, false
}
func (c *blockCache) put(path string, off, length uint64, data []byte) {
	if len(data) > c.capBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	k := fmt.Sprintf("%s:%d:%d", path, off, length)
	if _, ok := c.items[k]; ok {
		return
	}
	for c.used+len(data) > c.capBytes {
		back := c.ll.Back()
		if back == nil {
			break
		}
		it := back.Value.(*cacheItem)
		delete(c.items, it.key)
		c.used -= len(it.data)
		c.ll.Remove(back)
	}
	cp := append([]byte(nil), data...)
	c.items[k] = c.ll.PushFront(&cacheItem{k, cp})
	c.used += len(cp)
}

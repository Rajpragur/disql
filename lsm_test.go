package main

import (
	"fmt"
	"path/filepath"
	"testing"
)

// TestLSMPutGet verifies basic put-then-get on a single engine.
func TestLSMPutGet(t *testing.T) {
	dir := t.TempDir()
	lsm, err := NewLSM(DefaultConfig(dir))
	if err != nil {
		t.Fatalf("NewLSM: %v", err)
	}
	defer lsm.Close()

	err = lsm.Put("hello", []byte("world"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	val, ok := lsm.Get("hello")
	if !ok {
		t.Fatal("Get: key not found")
	}
	if string(val) != "world" {
		t.Fatalf("Get: expected 'world', got '%s'", string(val))
	}
}

// TestLSMGetMissing returns false for non-existent keys.
func TestLSMGetMissing(t *testing.T) {
	dir := t.TempDir()
	lsm, _ := NewLSM(DefaultConfig(dir))
	defer lsm.Close()

	_, ok := lsm.Get("nonexistent")
	if ok {
		t.Fatal("Get should return false for missing key")
	}
}

// TestLSMOverwrite verifies the latest write wins.
func TestLSMOverwrite(t *testing.T) {
	dir := t.TempDir()
	lsm, _ := NewLSM(DefaultConfig(dir))
	defer lsm.Close()

	lsm.Put("key", []byte("v1"))
	lsm.Put("key", []byte("v2"))

	val, ok := lsm.Get("key")
	if !ok {
		t.Fatal("key not found")
	}
	if string(val) != "v2" {
		t.Fatalf("expected v2 (latest), got %s", string(val))
	}
}

// TestLSMDelete verifies delete + tombstone behavior.
func TestLSMDelete(t *testing.T) {
	dir := t.TempDir()
	lsm, _ := NewLSM(DefaultConfig(dir))
	defer lsm.Close()

	lsm.Put("key", []byte("value"))
	lsm.Delete("key")

	_, ok := lsm.Get("key")
	if ok {
		t.Fatal("Get after Delete should return false")
	}
}

// TestLSMScan verifies range scans.
func TestLSMScan(t *testing.T) {
	dir := t.TempDir()
	lsm, _ := NewLSM(DefaultConfig(dir))
	defer lsm.Close()

	lsm.Put("a", []byte("1"))
	lsm.Put("b", []byte("2"))
	lsm.Put("c", []byte("3"))
	lsm.Put("d", []byte("4"))

	entries, err := lsm.Scan("b", "d")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("Scan[b,d): expected 2 entries, got %d", len(entries))
	}
	if entries[0].Key != "b" || entries[1].Key != "c" {
		t.Fatalf("Scan returned wrong keys: %v", entries)
	}
}

// TestLSMPersistence verifies data survives a close + reopen cycle.
func TestLSMPersistence(t *testing.T) {
	dir := t.TempDir()

	// Write data
	lsm1, _ := NewLSM(DefaultConfig(dir))
	lsm1.Put("persist", []byte("test"))
	lsm1.Close()

	// Reopen and read
	lsm2, _ := NewLSM(DefaultConfig(dir))
	defer lsm2.Close()

	val, ok := lsm2.Get("persist")
	if !ok {
		t.Fatal("data lost after restart")
	}
	if string(val) != "test" {
		t.Fatalf("wrong value after restart: %s", string(val))
	}
}

// TestLSMFlush forces a memtable flush and verifies data is intact.
func TestLSMFlush(t *testing.T) {
	dir := t.TempDir()

	// Create with tiny memtable (256 bytes) to force flushes
	config := Config{
		DataDir:          dir,
		MaxMemtableSize:  256,
		CompactThreshold: 100, // effectively disable compaction
	}
	lsm, _ := NewLSM(config)
	defer lsm.Close()

	// Insert many entries to trigger flush
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%03d", i)
		lsm.Put(key, []byte(fmt.Sprintf("val%03d", i)))
	}

	// All keys should be readable after flush
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%03d", i)
		val, ok := lsm.Get(key)
		if !ok {
			t.Fatalf("key %s lost after flush", key)
		}
		expected := fmt.Sprintf("val%03d", i)
		if string(val) != expected {
			t.Fatalf("key %s: expected %s, got %s", key, expected, string(val))
		}
	}

	stats := lsm.Stats()
	t.Logf("Stats: %+v", stats)
}

// TestLSMCompaction triggers compaction and verifies correctness.
func TestLSMCompaction(t *testing.T) {
	dir := t.TempDir()

	config := Config{
		DataDir:          dir,
		MaxMemtableSize:  256,
		CompactThreshold: 2, // compact after 2 SSTables
	}
	lsm, _ := NewLSM(config)
	defer lsm.Close()

	// Write enough to create multiple SSTables and trigger compaction
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("key%04d", i)
		lsm.Put(key, []byte(fmt.Sprintf("val%04d", i)))
	}

	// Verify all data survived compaction
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("key%04d", i)
		val, ok := lsm.Get(key)
		if !ok {
			t.Fatalf("key %s lost after compaction", key)
		}
		expected := fmt.Sprintf("val%04d", i)
		if string(val) != expected {
			t.Fatalf("key %s: expected %s, got %s", key, expected, string(val))
		}
	}

	stats := lsm.Stats()
	t.Logf("After compaction: %+v", stats)
}

// TestLSMDeletePersist verifies tombstones work across restarts.
func TestLSMDeletePersist(t *testing.T) {
	dir := t.TempDir()

	lsm1, _ := NewLSM(DefaultConfig(dir))
	lsm1.Put("alive", []byte("here"))
	lsm1.Put("dead", []byte("gone"))
	lsm1.Delete("dead")
	lsm1.Close()

	lsm2, _ := NewLSM(DefaultConfig(dir))
	defer lsm2.Close()

	// Alive should still exist
	val, ok := lsm2.Get("alive")
	if !ok || string(val) != "here" {
		t.Fatal("alive key lost")
	}

	// Dead should be... dead
	_, ok = lsm2.Get("dead")
	if ok {
		t.Fatal("dead key survived delete across restart")
	}
}

// TestWALAppendReplay tests the WAL in isolation.
func TestWALAppendReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	w, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}

	w.Append(Entry{Key: "k1", Value: []byte("v1"), Timestamp: 1})
	w.Append(Entry{Key: "k2", Value: []byte("v2"), Timestamp: 2})
	w.Append(Entry{Key: "k3", Value: nil, Timestamp: 3, Deleted: true})
	w.Close()

	w2, _ := OpenWAL(path)
	entries, err := w2.Replay()
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	w2.Close()

	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}
	if entries[0].Key != "k1" || string(entries[0].Value) != "v1" {
		t.Fatal("first entry corrupted")
	}
	if !entries[2].Deleted {
		t.Fatal("tombstone flag lost")
	}
}

// TestWALTruncate verifies WAL clears after truncation.
func TestWALTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trunc.wal")

	w, _ := OpenWAL(path)
	w.Append(Entry{Key: "k1", Value: []byte("v1"), Timestamp: 1})
	w.Truncate()
	w.Close()

	w2, _ := OpenWAL(path)
	entries, _ := w2.Replay()
	w2.Close()

	if len(entries) != 0 {
		t.Fatalf("expected 0 entries after truncate, got %d", len(entries))
	}
}

// TestBloomFilterBasic tests the standalone bloom filter.
func TestBloomFilterBasic(t *testing.T) {
	bf := NewBloomFilter(100, 0.01)

	bf.Add("hello")
	bf.Add("world")

	if !bf.Contains("hello") {
		t.Fatal("Bloom filter should contain 'hello'")
	}
	if !bf.Contains("world") {
		t.Fatal("Bloom filter should contain 'world'")
	}

	// False positive is possible but unlikely with 2/100 entries
	if bf.Contains("absent") {
		t.Log("False positive on 'absent' (unlikely but possible)")
	}
}

// TestBloomFilterNoFalseNegatives verifies a key that was added is always found.
func TestBloomFilterNoFalseNegatives(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)

	keys := make([]string, 100)
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%03d", i)
		keys[i] = key
		bf.Add(key)
	}

	for _, key := range keys {
		if !bf.Contains(key) {
			t.Fatalf("Bloom filter false negative for %s — this should never happen", key)
		}
	}
}

// TestBloomFilterSerialize round-trips the bloom filter.
func TestBloomFilterSerialize(t *testing.T) {
	bf := NewBloomFilter(100, 0.01)
	bf.Add("hello")
	bf.Add("world")

	serialized := bf.Serialize()
	restored := DeserializeBloomFilter(serialized)

	if !restored.Contains("hello") {
		t.Fatal("restored filter lost 'hello'")
	}
	if !restored.Contains("world") {
		t.Fatal("restored filter lost 'world'")
	}
}

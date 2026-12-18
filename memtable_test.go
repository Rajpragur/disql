package main

import (
	"fmt"
	"testing"
)

func TestMemtablePutGet(t *testing.T) {
	m := NewMemtable()

	m.Put("hello", []byte("world"), 1)

	entry, ok := m.Get("hello")
	if !ok {
		t.Fatal("expected to find key 'hello', but it was missing")
	}
	if string(entry.Value) != "world" {
		t.Fatalf("expected value 'world', got '%s'", string(entry.Value))
	}
	if entry.Timestamp != 1 {
		t.Fatalf("expected timestamp 1, got %d", entry.Timestamp)
	}
}

func TestMemtableGetMissing(t *testing.T) {
	m := NewMemtable()

	_, ok := m.Get("nonexistent")
	if ok {
		t.Fatal("expected key to be missing, but Get returned true")
	}
}

func TestMemtableOverwrite(t *testing.T) {
	m := NewMemtable()

	m.Put("key", []byte("v1"), 1)
	m.Put("key", []byte("v2"), 2)

	entry, ok := m.Get("key")
	if !ok {
		t.Fatal("expected to find key")
	}
	if string(entry.Value) != "v2" {
		t.Fatalf("expected 'v2' (latest write), got '%s'", string(entry.Value))
	}
	if entry.Timestamp != 2 {
		t.Fatalf("expected timestamp 2, got %d", entry.Timestamp)
	}
}

func TestMemtableDelete(t *testing.T) {
	m := NewMemtable()

	m.Put("key1", []byte("val1"), 1)
	m.Delete("key1", 2)

	entry, ok := m.Get("key1")
	if !ok {
		t.Fatal("tombstone should exist — it must be found so the read path knows this key was deleted")
	}
	if !entry.Deleted {
		t.Fatal("entry should be marked as deleted (tombstone)")
	}
	if entry.Timestamp != 2 {
		t.Fatalf("expected timestamp 2 for tombstone, got %d", entry.Timestamp)
	}
}

func TestMemtableSortedEntries(t *testing.T) {
	m := NewMemtable()

	m.Put("zebra", []byte("z"), 1)
	m.Put("apple", []byte("a"), 1)
	m.Put("mango", []byte("m"), 1)

	entries := m.AllEntries()
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}

	if entries[0].Key != "apple" {
		t.Fatalf("expected first key 'apple', got '%s'", entries[0].Key)
	}
	if entries[1].Key != "mango" {
		t.Fatalf("expected second key 'mango', got '%s'", entries[1].Key)
	}
	if entries[2].Key != "zebra" {
		t.Fatalf("expected third key 'zebra', got '%s'", entries[2].Key)
	}
}

func TestMemtableSize(t *testing.T) {
	m := NewMemtable()

	m.Put("k", []byte("v"), 1)
	// "k" = 1 byte + "v" = 1 byte → 2 bytes

	if m.Size() != 2 {
		t.Fatalf("expected size 2, got %d", m.Size())
	}

	m.Put("longer-key", []byte("longer-value"), 2)
	if m.Size() != 24 {
		t.Fatalf("expected size 24, got %d", m.Size())
	}
}

func TestMemtableFreeze(t *testing.T) {
	m := NewMemtable()
	m.Put("before", []byte("frozen"), 1)

	ok := m.Freeze()
	if !ok {
		t.Fatal("Freeze should return true for a non-empty, unfrozen memtable")
	}
	if !m.IsFrozen() {
		t.Fatal("memtable should be frozen after Freeze()")
	}

	m.Put("after", []byte("should-not-exist"), 2)
	_, found := m.Get("after")
	if found {
		t.Fatal("write after freeze should be rejected — entry should not exist")
	}

	entry, ok := m.Get("before")
	if !ok {
		t.Fatal("frozen memtable should still be readable")
	}
	if string(entry.Value) != "frozen" {
		t.Fatalf("expected 'frozen', got '%s'", string(entry.Value))
	}
}

func TestMemtableFreezeEmpty(t *testing.T) {
	m := NewMemtable()
	ok := m.Freeze()
	if ok {
		t.Fatal("Freeze on empty memtable should return false — nothing to flush")
	}
}

func TestMemtableRangeScan(t *testing.T) {
	m := NewMemtable()

	m.Put("a", []byte("1"), 1)
	m.Put("b", []byte("2"), 1)
	m.Put("c", []byte("3"), 1)
	m.Put("d", []byte("4"), 1)
	m.Put("e", []byte("5"), 1)

	result := m.RangeScan("b", "d")
	if len(result) != 2 {
		t.Fatalf("expected 2 entries in range [b, d), got %d", len(result))
	}
	if result[0].Key != "b" {
		t.Fatalf("expected first result 'b', got '%s'", result[0].Key)
	}
	if result[1].Key != "c" {
		t.Fatalf("expected second result 'c', got '%s'", result[1].Key)
	}
}

func TestMemtableCount(t *testing.T) {
	m := NewMemtable()
	if m.Count() != 0 {
		t.Fatalf("expected 0 entries, got %d", m.Count())
	}

	m.Put("a", []byte("1"), 1)
	m.Put("b", []byte("2"), 1)
	m.Delete("c", 2)
	if m.Count() != 3 {
		t.Fatalf("expected 3 entries (2 puts + 1 tombstone), got %d", m.Count())
	}
}

func TestSkipListStructure(t *testing.T) {
	m := NewMemtable()
	for i := 0; i < 100; i++ {
		m.Put(fmt.Sprintf("key%03d", i), []byte("v"), uint64(i))
	}
	t.Logf("After 100 inserts: max level = %d, count = %d", m.level, m.Count())
	t.Logf("\nSkip list structure:\n%s", m.DebugLevels())
}

func TestSkipListLargeScale(t *testing.T) {
	m := NewMemtable()
	n := 5000
	for i := n - 1; i >= 0; i-- {
		m.Put(fmt.Sprintf("key%06d", i), []byte("value"), uint64(i))
	}
	if m.Count() != n {
		t.Fatalf("expected %d entries, got %d", n, m.Count())
	}
	for i := 0; i < n; i++ {
		entry, ok := m.Get(fmt.Sprintf("key%06d", i))
		if !ok {
			t.Fatalf("missing key key%06d", i)
		}
		if entry.Timestamp != uint64(i) {
			t.Fatalf("wrong timestamp for key%06d: expected %d, got %d", i, i, entry.Timestamp)
		}
	}
	entries := m.AllEntries()
	if len(entries) != n {
		t.Fatalf("AllEntries returned %d entries, expected %d", len(entries), n)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Key >= entries[i].Key {
			t.Fatalf("entries not sorted: %s >= %s", entries[i-1].Key, entries[i].Key)
		}
	}
	result := m.RangeScan("key000100", "key000200")
	if len(result) != 100 {
		t.Fatalf("RangeScan expected 100 entries, got %d", len(result))
	}
	t.Logf("5000 entries: max level = %d", m.level)
}

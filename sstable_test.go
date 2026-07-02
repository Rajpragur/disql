package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestSSTableWriteRead verifies the basic write-then-read cycle.
func TestSSTableWriteRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.sst")

	// Create sorted entries (must be sorted — this is the memtable's guarantee)
	entries := []Entry{
		{Key: "apple", Value: []byte("red"), Timestamp: 1, Deleted: false},
		{Key: "banana", Value: []byte("yellow"), Timestamp: 2, Deleted: false},
		{Key: "cherry", Value: []byte("red"), Timestamp: 3, Deleted: false},
	}

	err := WriteSSTable(path, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	// Verify the file exists and has a reasonable size
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("SSTable file not found: %v", err)
	}
	t.Logf("SSTable file size: %d bytes", stat.Size())

	sst, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	// Test Get for each entry
	tests := []struct {
		key      string
		wantOK   bool
		wantVal  string
	}{
		{"apple", true, "red"},
		{"banana", true, "yellow"},
		{"cherry", true, "red"},
		{"durian", false, ""},       // not in SSTable
		{"aardvark", false, ""},     // before first key
		{"zebra", false, ""},        // after last key
		{"apricot", false, ""},      // between apple and banana
	}

	for _, tc := range tests {
		entry, ok := sst.Get(tc.key)
		if ok != tc.wantOK {
			t.Errorf("Get(%q): ok=%v, want %v", tc.key, ok, tc.wantOK)
			continue
		}
		if ok && string(entry.Value) != tc.wantVal {
			t.Errorf("Get(%q): value=%q, want %q", tc.key, string(entry.Value), tc.wantVal)
		}
	}
}

// TestSSTableTombstone verifies that deleted entries are stored and retrievable.
func TestSSTableTombstone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tombstone.sst")

	entries := []Entry{
		{Key: "alive", Value: []byte("data"), Timestamp: 1, Deleted: false},
		{Key: "dead", Value: nil, Timestamp: 2, Deleted: true}, // tombstone
	}

	err := WriteSSTable(path, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	sst, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	// Tombstone should be readable (Deleted flag is true)
	entry, ok := sst.Get("dead")
	if !ok {
		t.Fatal("tombstone entry should be found")
	}
	if !entry.Deleted {
		t.Fatal("entry should be marked as Deleted")
	}
	if entry.Timestamp != 2 {
		t.Fatalf("wrong timestamp: got %d, want 2", entry.Timestamp)
	}

	// Normal entry still works
	entry, ok = sst.Get("alive")
	if !ok {
		t.Fatal("alive entry should be found")
	}
	if entry.Deleted {
		t.Fatal("alive entry should not be marked Deleted")
	}
}

// TestSSTableScan verifies range scans work correctly.
func TestSSTableScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scan.sst")

	// Create a bunch of entries: a, b, c, d, e, f, g
	entries := make([]Entry, 7)
	letters := []string{"a", "b", "c", "d", "e", "f", "g"}
	for i, l := range letters {
		entries[i] = Entry{
			Key:       l,
			Value:     []byte(fmt.Sprintf("val-%s", l)),
			Timestamp: uint64(i + 1),
		}
	}

	err := WriteSSTable(path, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	sst, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	// Scan from "b" (inclusive) to "f" (exclusive) → should get b, c, d, e
	result, err := sst.Scan("b", "f")
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(result) != 4 {
		t.Fatalf("Scan[b, f): expected 4 entries, got %d", len(result))
	}
	if result[0].Key != "b" {
		t.Fatalf("Scan first: expected 'b', got '%s'", result[0].Key)
	}
	if result[3].Key != "e" {
		t.Fatalf("Scan last: expected 'e', got '%s'", result[3].Key)
	}

	// Full table scan (empty to empty → all keys)
	result, err = sst.Scan("", "z")
	if err != nil {
		t.Fatalf("Full scan failed: %v", err)
	}
	if len(result) != 7 {
		t.Fatalf("Full scan: expected 7 entries, got %d", len(result))
	}
}

// TestSSTableLargeData verifies correctness with many entries.
func TestSSTableLargeData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "large.sst")

	n := 5000
	entries := make([]Entry, n)
	for i := 0; i < n; i++ {
		entries[i] = Entry{
			Key:       fmt.Sprintf("key%06d", i),
			Value:     []byte(fmt.Sprintf("value%06d", i)),
			Timestamp: uint64(i),
		}
	}

	err := WriteSSTable(path, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	sst, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	// Spot-check 100 random-ish keys
	for i := 100; i < n; i += 113 {
		key := fmt.Sprintf("key%06d", i%n)
		entry, ok := sst.Get(key)
		if !ok {
			t.Fatalf("key %s not found (should exist)", key)
		}
		expectedVal := fmt.Sprintf("value%s", key[3:])
		if string(entry.Value) != expectedVal {
			t.Fatalf("key %s: expected value %q, got %q", key, expectedVal, string(entry.Value))
		}
	}

	if n != int(sst.NumEntries()) {
		t.Fatalf("NumEntries: expected %d, got %d", n, sst.NumEntries())
	}
}

// TestSSTableMagicCheck verifies the footer validation catches corrupt files.
func TestSSTableMagicCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.sst")

	// Write a valid SSTable
	entries := []Entry{{Key: "a", Value: []byte("b"), Timestamp: 1}}
	if err := WriteSSTable(path, entries); err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	// Corrupt the magic number (last 4 bytes)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("cannot reopen: %v", err)
	}
	stat, _ := f.Stat()
	// Overwrite magic bytes with garbage
	f.WriteAt([]byte{0xFF, 0xFF, 0xFF, 0xFF}, stat.Size()-4)
	f.Close()

	// Should fail to open
	_, err = OpenSSTable(path)
	if err == nil {
		t.Fatal("OpenSSTable should have failed on corrupt magic number")
	}
	t.Logf("Expected error: %v", err)
}

// TestSSTableEmpty verifies empty SSTables work (edge case).
func TestSSTableEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.sst")

	err := WriteSSTable(path, []Entry{})
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	sst, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	_, ok := sst.Get("anything")
	if ok {
		t.Fatal("Get on empty SSTable should return false")
	}

	result, err := sst.Scan("a", "z")
	if err != nil {
		t.Fatalf("Scan on empty SSTable failed: %v", err)
	}
	if len(result) != 0 {
		t.Fatalf("Scan on empty SSTable should return 0 entries, got %d", len(result))
	}
}

// TestSSTableBinaryValues verifies entries with binary (non-UTF8) values.
func TestSSTableBinaryValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "binary.sst")

	binaryVal := []byte{0x00, 0xFF, 0xAB, 0x00, 0x01}
	entries := []Entry{
		{Key: "bin", Value: binaryVal, Timestamp: 1},
	}

	err := WriteSSTable(path, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	sst, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	entry, ok := sst.Get("bin")
	if !ok {
		t.Fatal("binary entry not found")
	}
	if len(entry.Value) != len(binaryVal) {
		t.Fatalf("binary value length mismatch: %d vs %d", len(entry.Value), len(binaryVal))
	}
	for i, b := range entry.Value {
		if b != binaryVal[i] {
			t.Fatalf("binary value mismatch at byte %d: %02X vs %02X", i, b, binaryVal[i])
		}
	}
}

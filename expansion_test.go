package main

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func openTmp(t *testing.T, mem int) (*LSM, string) {
	t.Helper()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	if mem > 0 {
		cfg.MaxMemtableSize = mem
	}
	l, err := NewLSM(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l, dir
}
func reopen(t *testing.T, dir string, mem int) *LSM {
	t.Helper()
	cfg := DefaultConfig(dir)
	if mem > 0 {
		cfg.MaxMemtableSize = mem
	}
	l, err := NewLSM(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
func mustGet(t *testing.T, l *LSM, k, want string) {
	t.Helper()
	v, ok := l.Get(k)
	if want == "" {
		if ok {
			t.Fatalf("%s=%q want missing", k, v)
		}
		return
	}
	if !ok || string(v) != want {
		t.Fatalf("%s=%q,%v want %q", k, v, ok, want)
	}
}

func TestStaleReadAfterReopen(t *testing.T) {
	l, dir := openTmp(t, 64)
	l.Put("k", []byte("v1-padding-padding-padding"))
	l.Put("k", []byte("v2-padding-padding-padding"))
	l.Put("x", []byte("padding-padding-padding-pad"))
	l.CrashClose()
	l2 := reopen(t, dir, 64)
	defer l2.Close()
	mustGet(t, l2, "k", "v2-padding-padding-padding")
}
func TestTombstoneNoResurrectionAfterReopen(t *testing.T) {
	l, dir := openTmp(t, 64)
	l.Put("k", []byte("v1-padding-padding-padding"))
	l.Delete("k")
	l.Put("x", []byte("padding-padding-padding-pad"))
	l.CrashClose()
	l2 := reopen(t, dir, 64)
	defer l2.Close()
	mustGet(t, l2, "k", "")
}
func TestSeqNotFileID(t *testing.T) {
	l, _ := openTmp(t, 0)
	defer l.Close()
	for i := 0; i < 5; i++ {
		l.Put(fmt.Sprintf("k%d", i), []byte("v"))
	}
	if l.man.NextSeq != 6 || l.man.NextFileID != 1 {
		t.Fatalf("seq=%d fileID=%d", l.man.NextSeq, l.man.NextFileID)
	}
}
func TestTornWALTailTruncated(t *testing.T) {
	l, dir := openTmp(t, 0)
	l.Put("a", []byte("1"))
	l.CrashClose()
	f, _ := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_APPEND|os.O_WRONLY, 0644)
	f.Write([]byte("DQLB\x00\x00\x10partial-garbage"))
	f.Close()
	l2 := reopen(t, dir, 0)
	mustGet(t, l2, "a", "1")
	l2.Put("b", []byte("2"))
	l2.CrashClose()
	l3 := reopen(t, dir, 0)
	defer l3.Close()
	mustGet(t, l3, "a", "1")
	mustGet(t, l3, "b", "2")
}
func TestOrphanSSTCleanedMissingManifestSSTErrors(t *testing.T) {
	l, dir := openTmp(t, 64)
	l.Put("a", []byte("padding-padding-padding-padding"))
	l.Close()
	// orphan not in manifest
	WriteSSTable(filepath.Join(dir, "sst-999999.sst"), []Entry{{Key: "ghost", Value: []byte("x"), Timestamp: 999}})
	l2 := reopen(t, dir, 0)
	mustGet(t, l2, "ghost", "")
	if _, err := os.Stat(filepath.Join(dir, "sst-999999.sst")); !os.IsNotExist(err) {
		t.Fatal("orphan not cleaned")
	}
	l2.Close()
	// remove a live SST -> open must error, not silently lose data
	names, _ := filepath.Glob(filepath.Join(dir, "sst-*.sst"))
	if len(names) == 0 {
		t.Skip("no sst flushed")
	}
	os.Remove(names[0])
	if _, err := NewLSM(DefaultConfig(dir)); err == nil {
		t.Fatal("missing live SST should error")
	}
}
func TestWALNotTruncatedWithUnflushedActive(t *testing.T) {
	l, dir := openTmp(t, 128)
	l.Put("a", []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	l.Put("b", []byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")) // flush likely
	l.Put("c", []byte("3"))                                        // active, in WAL
	l.CrashClose()
	l2 := reopen(t, dir, 128)
	defer l2.Close()
	mustGet(t, l2, "c", "3")
}
func TestSnapshotIsolationAcrossFlushCompaction(t *testing.T) {
	l, _ := openTmp(t, 128)
	defer l.Close()
	l.Put("k", []byte("v1"))
	snap := l.Snapshot()
	l.Put("k", []byte("v2-padding-padding-padding-padding"))
	l.Put("x", []byte("padding-padding-padding-padding-pad"))
	l.CompactNow()
	if v, ok := snap.Get("k"); !ok || string(v) != "v1" {
		t.Fatalf("snap=%q %v", v, ok)
	}
	mustGet(t, l, "k", "v2-padding-padding-padding-padding")
	snap.Release()
	l.CompactNow()
	mustGet(t, l, "k", "v2-padding-padding-padding-padding")
}
func TestSnapshotDeleteVisibilityAndScan(t *testing.T) {
	l, _ := openTmp(t, 0)
	defer l.Close()
	l.Put("a", []byte("1"))
	l.Put("b", []byte("2"))
	snap := l.Snapshot()
	defer snap.Release()
	l.Delete("a")
	l.Put("b", []byte("22"))
	entries, _ := snap.Scan("a", "c")
	if len(entries) != 2 || string(entries[0].Value) != "1" {
		t.Fatalf("snap scan %+v", entries)
	}
	mustGet(t, l, "a", "")
}
func TestAtomicBatchAllOrNoneRecovery(t *testing.T) {
	l, dir := openTmp(t, 0)
	b := &Batch{}
	b.Put("a", []byte("1"))
	b.Put("b", []byte("2"))
	b.Put("a", []byte("3")) // repeated key, highest ordinal wins
	if err := l.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	mustGet(t, l, "a", "3")
	l.CrashClose()
	// Corrupt last WAL byte -> whole batch frame invalid, none visible.
	walPath := filepath.Join(dir, "wal.log")
	data, _ := os.ReadFile(walPath)
	data[len(data)-1] ^= 0xff
	os.WriteFile(walPath, data, 0644)
	l2 := reopen(t, dir, 0)
	defer l2.Close()
	mustGet(t, l2, "a", "")
	mustGet(t, l2, "b", "")
}
func TestBatchRecoveryIntact(t *testing.T) {
	l, dir := openTmp(t, 0)
	b := &Batch{}
	for i := 0; i < 32; i++ {
		b.Put(fmt.Sprintf("k%02d", i), []byte("v"))
	}
	l.WriteBatch(b)
	l.CrashClose()
	l2 := reopen(t, dir, 0)
	defer l2.Close()
	for i := 0; i < 32; i++ {
		mustGet(t, l2, fmt.Sprintf("k%02d", i), "v")
	}
}
func TestRandomizedModelWithSnapshots(t *testing.T) {
	l, dir := openTmp(t, 512)
	rng := rand.New(rand.NewSource(42))
	model := map[string]string{}
	type snapState struct {
		s *Snapshot
		m map[string]string
	}
	var snaps []snapState
	for i := 0; i < 600; i++ {
		k := fmt.Sprintf("k%02d", rng.Intn(30))
		switch rng.Intn(10) {
		case 0, 1:
			l.Delete(k)
			delete(model, k)
		case 2:
			cp := map[string]string{}
			for kk, v := range model {
				cp[kk] = v
			}
			snaps = append(snaps, snapState{l.Snapshot(), cp})
		default:
			v := fmt.Sprintf("v%d", i)
			l.Put(k, []byte(v))
			model[k] = v
		}
		if i == 300 {
			l.CrashClose()
			l = reopen(t, dir, 512)
			snaps = nil // snapshots do not survive restart
		}
	}
	defer l.Close()
	for k, v := range model {
		mustGet(t, l, k, v)
	}
	for _, ss := range snaps {
		for k, v := range ss.m {
			got, ok := ss.s.Get(k)
			if !ok || string(got) != v {
				t.Fatalf("snap %s=%q want %q", k, got, v)
			}
		}
		ss.s.Release()
	}
	if m := l.Metrics(); m.ActiveSnapshots != 0 {
		t.Fatalf("snapshots leaked %d", m.ActiveSnapshots)
	}
}
func TestMetricsAndCache(t *testing.T) {
	l, _ := openTmp(t, 32)
	defer l.Close()
	l.Put("k", []byte("padding-padding-padding-padding-pad"))
	l.Put("x", []byte("padding-padding-padding-padding-pad"))
	mustGet(t, l, "k", "padding-padding-padding-padding-pad")
	mustGet(t, l, "k", "padding-padding-padding-padding-pad")
	m := l.Metrics()
	if m.Batches < 2 || m.Flushes < 1 {
		t.Fatalf("metrics %+v", m)
	}
	if m.CacheHits+m.CacheMisses == 0 {
		t.Fatalf("cache unused %+v", m)
	}
}
func TestRepeatedRecoveryIdempotent(t *testing.T) {
	l, dir := openTmp(t, 128)
	l.Put("a", []byte("padding-padding-padding-padding"))
	l.Put("b", []byte("2"))
	l.CrashClose()
	for i := 0; i < 3; i++ {
		l = reopen(t, dir, 128)
		mustGet(t, l, "a", "padding-padding-padding-padding")
		mustGet(t, l, "b", "2")
		l.CrashClose()
	}
}

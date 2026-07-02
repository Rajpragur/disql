package main

import (
	"fmt"
	"testing"
)

// Fast benchmarks — purely in-memory, no disk I/O beyond normal filesystem.

func BenchmarkMemtablePut(b *testing.B) {
	m := NewMemtable()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Put(fmt.Sprintf("key%08d", i), []byte("value"), uint64(i))
	}
}

func BenchmarkMemtableGet(b *testing.B) {
	m := NewMemtable()
	for i := 0; i < 10000; i++ {
		m.Put(fmt.Sprintf("key%08d", i), []byte("value"), uint64(i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Get(fmt.Sprintf("key%08d", i%10000))
	}
}

func BenchmarkMemtableRangeScan_100(b *testing.B) {
	m := NewMemtable()
	for i := 0; i < 10000; i++ {
		m.Put(fmt.Sprintf("key%08d", i), []byte("value"), uint64(i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := fmt.Sprintf("key%08d", i%9000)
		end := fmt.Sprintf("key%08d", (i%9000)+100)
		m.RangeScan(start, end)
	}
}

func BenchmarkBloomAdd(b *testing.B) {
	bf := NewBloomFilter(b.N, 0.01)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bf.Add(fmt.Sprintf("key%08d", i))
	}
}

func BenchmarkBloomContains(b *testing.B) {
	bf := NewBloomFilter(100000, 0.01)
	for i := 0; i < 100000; i++ {
		bf.Add(fmt.Sprintf("key%08d", i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bf.Contains(fmt.Sprintf("key%08d", i%100000))
	}
}

func BenchmarkSSTableWrite(b *testing.B) {
	path := b.TempDir() + "/bench.sst"
	entries := make([]Entry, b.N)
	for i := 0; i < b.N; i++ {
		entries[i] = Entry{
			Key: fmt.Sprintf("key%08d", i), Value: []byte("value"), Timestamp: uint64(i),
		}
	}
	b.ResetTimer()
	WriteSSTable(path, entries)
}

func BenchmarkSSTableGet(b *testing.B) {
	path := b.TempDir() + "/bench.sst"
	n := 10000
	entries := make([]Entry, n)
	for i := 0; i < n; i++ {
		entries[i] = Entry{
			Key: fmt.Sprintf("key%08d", i), Value: []byte("value"), Timestamp: uint64(i),
		}
	}
	WriteSSTable(path, entries)
	sst, _ := OpenSSTable(path)
	defer sst.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sst.Get(fmt.Sprintf("key%08d", i%n))
	}
}

func BenchmarkSSTableScan_100(b *testing.B) {
	path := b.TempDir() + "/bench.sst"
	n := 10000
	entries := make([]Entry, n)
	for i := 0; i < n; i++ {
		entries[i] = Entry{
			Key: fmt.Sprintf("key%08d", i), Value: []byte("value"), Timestamp: uint64(i),
		}
	}
	WriteSSTable(path, entries)
	sst, _ := OpenSSTable(path)
	defer sst.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := fmt.Sprintf("key%08d", i%9000)
		end := fmt.Sprintf("key%08d", (i%9000)+100)
		sst.Scan(start, end)
	}
}

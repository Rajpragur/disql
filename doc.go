// Package main — LSM-Tree Key-Value Store
//
// A self-contained storage engine built from scratch in Go:
//   - Memtable (skip list — in-memory sorted write buffer)
//   - SSTable (immutable on-disk sorted file with Bloom filter + index + footer)
//   - Bloom filter (probabilistic "definitely not here" check)
//   - Write-ahead log (crash recovery with CRC checksums)
//   - Compaction (merge SSTables, deduplicate, drop tombstones)
//   - LSM Engine (wires everything together)
//
// Usage:
//
//	go build -o distkv . && ./distkv
package main

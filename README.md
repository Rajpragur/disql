# disql

A key-value storage engine built from scratch in Go. Uses an LSM-tree (log-structured merge-tree) — the same architecture powering RocksDB, LevelDB, and Cassandra.

Zero external dependencies.

## What's inside

| Component | What it does |
|---|---|
| **Skip list memtable** | In-memory sorted write buffer. O(log n) insert/lookup. |
| **SSTable** | Immutable on-disk sorted file with sparse index, Bloom filter, and CRC footer. |
| **Bloom filter** | Probabilistic "definitely not here" check. Skips SSTable reads. |
| **Write-ahead log** | Crash recovery via sequential append + fsync. CRC per entry. |
| **Compaction** | Merges SSTables, deduplicates, drops tombstones. |
| **LSM engine** | Wires everything together. Put, Get, Delete, Scan. |

## Quick start

```bash
go build -o disql .
./disql
```

```
disql> PUT name Alice
OK
disql> GET name
"Alice"
disql> SCAN a z
name  "Alice"
(1 rows)
disql> STATS
Active memtable:   1 entries, 12 bytes
SSTables:          0 files, 0 total entries
disql> QUIT
```

Data persists to `~/.disql/` across restarts.

## Test

```bash
go test -v              # 33 tests
go test -bench=. -benchmem  # Benchmarks
```

## Benchmarks (Apple M4)

| Op | Time |
|---|---|
| Memtable Put | 430 ns |
| Memtable Get | 325 ns |
| Bloom Add | 168 ns |
| SSTable Write (per entry) | 245 ns |
| SSTable Get (from disk) | 46 µs |

## Project structure

```
.
├── main.go              # CLI
├── memtable.go          # Skip list
├── bloom.go             # Bloom filter
├── sstable.go           # On-disk file format
├── wal.go               # Write-ahead log
├── compaction.go        # Merge + dedup
├── lsm.go               # Main engine
├── bench_test.go        # Benchmarks
└── *_test.go            # Tests
```

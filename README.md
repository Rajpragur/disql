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
| **LSM engine** | Put, Get, Delete, Scan, atomic write batches, MVCC snapshots. |
| **Manifest** | Authoritative live SSTable set; tmp-write, fsync, rename, dir-sync, manifest publish, then delete replaced files. Orphans cleaned, missing live files error. |
| **MVCC** | Internal key (key asc, commit seq desc, ordinal desc); snapshots read newest version at or before their seq across flush/compaction. |
| **Block cache + metrics** | Bounded LRU SSTable block cache; flush/compaction/WAL-sync/cache counters via `Metrics()`. |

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
go test -v              # 46 tests
go test -bench=. -benchmem  # Benchmarks
```

## Benchmarks

See [BENCHMARKS.md](BENCHMARKS.md) for methodology, environment, median-of-5 results with p50/p95/p99, and raw JSON. Run: `go run . bench`.

## Project structure

```
.
├── main.go              # CLI
├── memtable.go          # Skip list
├── bloom.go             # Bloom filter
├── sstable.go           # On-disk file format
├── wal.go               # Write-ahead log
├── compaction.go        # Merge + dedup
├── manifest.go          # Manifest, batches, snapshots, cache, metrics
├── bench.go             # Reproducible benchmark harness (`go run . bench`)
├── lsm.go               # Main engine
├── bench_test.go        # Benchmarks
└── *_test.go            # Tests
```

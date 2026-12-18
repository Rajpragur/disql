# Benchmarks

Methodology: `go run . bench`, fixed seed 42, 16B keys, 256B values, 5000 preloaded keys, 256KiB memtable (forces flush/SSTable path), 1 warmup + 5 reps, median reported with min–max range. Durable = fsync per WAL batch frame. Non-durable = fsync disabled, reported separately and not comparable as durable.

Environment for numbers below: go1.23.4, linux/amd64, 4 CPUs, Linux VM (not Apple M4; fsync cost on this VM filesystem is not representative of laptop SSD). Re-run on target hardware before quoting externally. Raw JSON: `bench-raw.json` (regenerate with `DISQL_BENCH_OUT=bench-raw.json go run . bench`).

| Workload | median ops/s | range ops/s | p50 µs | p95 µs | p99 µs |
|---|---:|---:|---:|---:|---:|
| durable_batch32_write | 110,561 | 106,643–134,932 | 1.1 | 6.8 | 40.3 |
| durable_single_write | 73,223 | 43,446–80,127 | 4.4 | 6.4 | 20.6 |
| nondurable_write | 89,679 | 87,367–99,494 | 3.7 | 5.9 | 15.9 |
| point_read_hit | 98,124 | 84,096–107,036 | 7.3 | 26.2 | 72.3 |
| mixed_80read_20write | 89,514 | 82,790–94,074 | 7.3 | 24.7 | 91.0 |
| scan_100 | 404,925 | 355,217–502,899 | 71.1 | 1130.0 | 1968.5 |

Notes: point reads hit memtable + SSTables with Bloom filters and an 8MiB LRU block cache; scan_100 latency is per 100-key scan, ops/s counts keys. Old M4 micro-benchmark table was removed: no methodology or raw output backed it.

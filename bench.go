package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"
)

// disql bench: reproducible harness. Fixed seed, 16B keys / 256B values,
// warmup + >=5 reps, median + range, p50/p95/p99 per rep (median reported).
// Durable (fsync per batch) and non-durable reported separately, never mixed.
type benchResult struct {
	Workload  string  `json:"workload"`
	Ops       int     `json:"ops"`
	MedianOps float64 `json:"median_ops_per_sec"`
	MinOps    float64 `json:"min_ops_per_sec"`
	MaxOps    float64 `json:"max_ops_per_sec"`
	P50Us     float64 `json:"median_p50_us"`
	P95Us     float64 `json:"median_p95_us"`
	P99Us     float64 `json:"median_p99_us"`
}

func percentile(sorted []time.Duration, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(q * float64(len(sorted)-1))
	return float64(sorted[i].Nanoseconds()) / 1000.0
}
func medianF(xs []float64) float64 {
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return s[len(s)/2]
}

func runBench() error {
	reps := 5
	n := 5000
	if v := os.Getenv("DISQL_BENCH_N"); v != "" {
		fmt.Sscanf(v, "%d", &n)
	}
	key := func(i int) string { return fmt.Sprintf("key-%012d", i) } // 16B
	val := make([]byte, 256)
	rand.New(rand.NewSource(1)).Read(val)

	workloads := []struct {
		name string
		sync bool
		fn   func(l *LSM, rng *rand.Rand) []time.Duration
	}{
		{"durable_batch32_write", true, func(l *LSM, rng *rand.Rand) []time.Duration {
			var lat []time.Duration
			for i := 0; i < n; i += 32 {
				b := &Batch{}
				for j := 0; j < 32; j++ {
					b.Put(key(rng.Intn(n)), val)
				}
				t0 := time.Now()
				l.WriteBatch(b)
				lat = append(lat, time.Since(t0)/32)
			}
			return lat
		}},
		{"durable_single_write", true, func(l *LSM, rng *rand.Rand) []time.Duration {
			lat := make([]time.Duration, 0, 2000)
			for i := 0; i < 2000; i++ {
				t0 := time.Now()
				l.Put(key(rng.Intn(n)), val)
				lat = append(lat, time.Since(t0))
			}
			return lat
		}},
		{"nondurable_write", false, func(l *LSM, rng *rand.Rand) []time.Duration {
			lat := make([]time.Duration, 0, n)
			for i := 0; i < n; i++ {
				t0 := time.Now()
				l.Put(key(rng.Intn(n)), val)
				lat = append(lat, time.Since(t0))
			}
			return lat
		}},
		{"point_read_hit", false, func(l *LSM, rng *rand.Rand) []time.Duration {
			lat := make([]time.Duration, 0, n)
			for i := 0; i < n; i++ {
				t0 := time.Now()
				l.Get(key(rng.Intn(n)))
				lat = append(lat, time.Since(t0))
			}
			return lat
		}},
		{"mixed_80read_20write", false, func(l *LSM, rng *rand.Rand) []time.Duration {
			lat := make([]time.Duration, 0, n)
			for i := 0; i < n; i++ {
				t0 := time.Now()
				if rng.Intn(10) < 8 {
					l.Get(key(rng.Intn(n)))
				} else {
					l.Put(key(rng.Intn(n)), val)
				}
				lat = append(lat, time.Since(t0))
			}
			return lat
		}},
		{"scan_100", false, func(l *LSM, rng *rand.Rand) []time.Duration {
			lat := make([]time.Duration, 0, 500)
			for i := 0; i < 500; i++ {
				s := rng.Intn(n - 100)
				t0 := time.Now()
				l.Scan(key(s), key(s+100))
				lat = append(lat, time.Since(t0))
			}
			return lat
		}},
	}

	var results []benchResult
	for _, w := range workloads {
		var opsRates, p50s, p95s, p99s []float64
		ops := 0
		for rep := 0; rep < reps+1; rep++ { // rep 0 = warmup, discarded
			dir, err := os.MkdirTemp("", "disqlbench")
			if err != nil {
				return err
			}
			cfg := DefaultConfig(dir)
			cfg.DisableSync = !w.sync
			cfg.MaxMemtableSize = 256 * 1024 // force flush/SSTable path
			l, err := NewLSM(cfg)
			if err != nil {
				return err
			}
			// Preload for read workloads.
			b := &Batch{}
			for i := 0; i < n; i++ {
				b.Put(key(i), val)
				if b.Len() == 512 {
					l.WriteBatch(b)
					b = &Batch{}
				}
			}
			l.WriteBatch(b)
			rng := rand.New(rand.NewSource(42))
			t0 := time.Now()
			lat := w.fn(l, rng)
			elapsed := time.Since(t0)
			l.Close()
			os.RemoveAll(dir)
			if rep == 0 {
				continue
			}
			ops = len(lat)
			if w.name == "scan_100" {
				ops = len(lat) * 100
			}
			if w.name == "durable_batch32_write" {
				ops = len(lat) * 32
			}
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			opsRates = append(opsRates, float64(ops)/elapsed.Seconds())
			p50s = append(p50s, percentile(lat, 0.50))
			p95s = append(p95s, percentile(lat, 0.95))
			p99s = append(p99s, percentile(lat, 0.99))
		}
		sort.Float64s(opsRates)
		results = append(results, benchResult{w.name, ops, medianF(opsRates),
			opsRates[0], opsRates[len(opsRates)-1], medianF(p50s), medianF(p95s), medianF(p99s)})
	}
	out := map[string]interface{}{
		"go_version": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH,
		"cpus": runtime.NumCPU(), "seed": 42, "key_bytes": 16, "value_bytes": 256,
		"dataset_keys": n, "reps": reps, "warmup_reps": 1, "results": results,
	}
	enc, _ := json.MarshalIndent(out, "", " ")
	fmt.Println(string(enc))
	if path := os.Getenv("DISQL_BENCH_OUT"); path != "" {
		os.WriteFile(filepath.Clean(path), enc, 0644)
	}
	return nil
}

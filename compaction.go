package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

type Compactor struct {
	dataDir string
}

func NewCompactor(dataDir string) *Compactor {
	return &Compactor{dataDir: dataDir}
}

func (c *Compactor) Compact(inputPaths []string, outputID uint64) (string, int, error) {
	if len(inputPaths) == 0 {
		return "", 0, fmt.Errorf("no input SSTables to compact")
	}

	var allEntries []Entry
	for _, path := range inputPaths {
		sst, err := OpenSSTable(path)
		if err != nil {
			return "", 0, fmt.Errorf("opening %s: %w", path, err)
		}
		entries, err := sst.Scan("", "\xff\xff\xff\xff")
		sst.Close()
		if err != nil {
			return "", 0, fmt.Errorf("scanning %s: %w", path, err)
		}
		allEntries = append(allEntries, entries...)
	}

	if len(allEntries) == 0 {
		return "", 0, nil
	}

	sort.Slice(allEntries, func(i, j int) bool {
		if allEntries[i].Key != allEntries[j].Key {
			return allEntries[i].Key < allEntries[j].Key
		}
		return allEntries[i].Timestamp > allEntries[j].Timestamp
	})

	deduped := make([]Entry, 0, len(allEntries)/2)
	for i := 0; i < len(allEntries); i++ {
		if allEntries[i].Deleted {
			for i+1 < len(allEntries) && allEntries[i+1].Key == allEntries[i].Key {
				i++
			}
			continue
		}
		deduped = append(deduped, allEntries[i])
		for i+1 < len(allEntries) && allEntries[i+1].Key == allEntries[i].Key {
			i++
		}
	}

	outputPath := filepath.Join(c.dataDir, fmt.Sprintf("compact-%06d.sst", outputID))
	if err := WriteSSTable(outputPath, deduped); err != nil {
		return "", 0, fmt.Errorf("writing compacted SSTable: %w", err)
	}

	for _, path := range inputPaths {
		if err := os.Remove(path); err != nil {
			fmt.Printf("Warning: could not delete old SSTable %s: %v\n", path, err)
		}
	}

	return outputPath, len(deduped), nil
}

func (c *Compactor) CompactAllLevels(inputPaths []string, outputID uint64) (string, int, error) {
	return c.Compact(inputPaths, outputID)
}

// MergeEntries combines sorted entry slices, keeping newest version per key.
// Used by the read path when merging results from memtable + SSTables.
func MergeEntries(slices ...[]Entry) []Entry {
	total := 0
	for _, s := range slices {
		total += len(s)
	}
	if total == 0 {
		return nil
	}
	all := make([]Entry, 0, total)
	for _, s := range slices {
		all = append(all, s...)
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].Key != all[j].Key {
			return all[i].Key < all[j].Key
		}
		return all[i].Timestamp > all[j].Timestamp
	})
	result := make([]Entry, 0, len(all))
	for i := 0; i < len(all); i++ {
		if all[i].Deleted {
			for i+1 < len(all) && all[i+1].Key == all[i].Key {
				i++
			}
			continue
		}
		result = append(result, all[i])
		for i+1 < len(all) && all[i+1].Key == all[i].Key {
			i++
		}
	}
	return result
}

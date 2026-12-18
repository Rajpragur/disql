package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "bench" {
		if err := runBench(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	fmt.Println("disql v0.1.0 — LSM-Tree Key-Value Store")
	fmt.Println("Type commands: PUT key value, GET key, DEL key, SCAN start end, STATS, QUIT")
	fmt.Println()

	// Use ~/.disql for persistent storage, or ./data for testing
	dataDir := "./data"
	if home, err := os.UserHomeDir(); err == nil {
		dataDir = home + "/.disql"
	}

	config := Config{
		DataDir:          dataDir,
		MaxMemtableSize:  1 * 1024 * 1024, // 1MB for interactive use
		CompactThreshold: 4,
	}

	lsm, err := NewLSM(config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		fmt.Println("\nShutting down...")
		lsm.Close()
		fmt.Println("Done.")
	}()

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("disql> ")

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			fmt.Print("disql> ")
			continue
		}

		parts := strings.Fields(line)
		if len(parts) == 0 {
			fmt.Print("disql> ")
			continue
		}

		cmd := strings.ToUpper(parts[0])

		switch cmd {
		case "PUT":
			if len(parts) < 3 {
				fmt.Println("Usage: PUT <key> <value>")
				break
			}
			key := parts[1]
			value := []byte(strings.Join(parts[2:], " "))
			if err := lsm.Put(key, value); err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println("OK")
			}

		case "GET":
			if len(parts) < 2 {
				fmt.Println("Usage: GET <key>")
				break
			}
			key := parts[1]
			val, ok := lsm.Get(key)
			if !ok {
				fmt.Println("(nil)")
			} else {
				fmt.Printf("%q\n", string(val))
			}

		case "DEL":
			if len(parts) < 2 {
				fmt.Println("Usage: DEL <key>")
				break
			}
			key := parts[1]
			if err := lsm.Delete(key); err != nil {
				fmt.Printf("Error: %v\n", err)
			} else {
				fmt.Println("OK")
			}

		case "SCAN":
			if len(parts) < 3 {
				fmt.Println("Usage: SCAN <start> <end>")
				break
			}
			start, end := parts[1], parts[2]
			entries, err := lsm.Scan(start, end)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				break
			}
			if len(entries) == 0 {
				fmt.Println("(empty)")
			} else {
				for _, e := range entries {
					if e.Deleted {
						fmt.Printf("%s  (deleted)\n", e.Key)
					} else {
						fmt.Printf("%s  %q\n", e.Key, string(e.Value))
					}
				}
				fmt.Printf("(%d rows)\n", len(entries))
			}

		case "STATS":
			stats := lsm.Stats()
			fmt.Printf("Active memtable:   %d entries, %d bytes\n",
				stats["active_memtable_entries"], stats["active_memtable_size"])
			fmt.Printf("SSTables:          %d files, %d total entries\n",
				stats["sstable_count"], stats["total_sstable_entries"])

		case "QUIT", "EXIT":
			return

		case "HELP":
			fmt.Println("Commands:")
			fmt.Println("  PUT key value  — store a key-value pair")
			fmt.Println("  GET key        — retrieve a value by key")
			fmt.Println("  DEL key        — delete a key")
			fmt.Println("  SCAN start end — range scan [start, end)")
			fmt.Println("  STATS          — show engine statistics")
			fmt.Println("  QUIT           — exit")
			fmt.Println("  HELP           — show this help")

		default:
			fmt.Printf("Unknown command: %s (type HELP)\n", parts[0])
		}

		fmt.Print("disql> ")
	}
}

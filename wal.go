package main

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
)

// WAL frames: legacy single entry (crc+entry) and v2 batch frame
// ('DQLB' + payloadLen u32 + crc32(payload) + payload).
// Payload: seq u64, count u32, per op: keyLen u32 valLen u32 ordinal u32 flags u8 key val.
// A torn/corrupt tail is truncated to the last valid frame on recovery;
// acknowledged batches are all-or-none because CRC covers the whole batch.
type WAL struct {
	file *os.File
	path string
	sync bool
}

func OpenWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("opening WAL: %w", err)
	}
	return &WAL{file: file, path: path, sync: true}, nil
}

func (w *WAL) Append(entry Entry) error {
	return w.AppendBatch(entry.Timestamp, []Entry{entry})
}

func (w *WAL) AppendBatch(seq uint64, ops []Entry) error {
	payload := make([]byte, 12)
	binary.BigEndian.PutUint64(payload[0:8], seq)
	binary.BigEndian.PutUint32(payload[8:12], uint32(len(ops)))
	for _, e := range ops {
		hdr := make([]byte, 13)
		binary.BigEndian.PutUint32(hdr[0:4], uint32(len(e.Key)))
		binary.BigEndian.PutUint32(hdr[4:8], uint32(len(e.Value)))
		binary.BigEndian.PutUint32(hdr[8:12], e.Ordinal)
		if e.Deleted {
			hdr[12] = 1
		}
		payload = append(payload, hdr...)
		payload = append(payload, e.Key...)
		payload = append(payload, e.Value...)
	}
	frame := make([]byte, 12, 12+len(payload))
	copy(frame[0:4], "DQLB")
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(payload))
	frame = append(frame, payload...)
	n, err := w.file.Write(frame)
	if err != nil {
		return fmt.Errorf("WAL write: %w", err)
	}
	if n != len(frame) {
		return fmt.Errorf("WAL short write: %d of %d", n, len(frame))
	}
	if w.sync {
		return w.file.Sync()
	}
	return nil
}

type walBatch struct {
	Seq uint64
	Ops []Entry
}

// ReplayBatches returns valid batches and bytes consumed. Stops at first
// torn/corrupt frame (tail truncation point).
func (w *WAL) ReplayBatches() ([]walBatch, int64, error) {
	data, err := os.ReadFile(w.path)
	if err != nil {
		return nil, 0, err
	}
	var batches []walBatch
	pos := 0
	for pos < len(data) {
		if pos+4 <= len(data) && string(data[pos:pos+4]) == "DQLB" {
			if pos+12 > len(data) {
				break
			}
			plen := int(binary.BigEndian.Uint32(data[pos+4 : pos+8]))
			crc := binary.BigEndian.Uint32(data[pos+8 : pos+12])
			if plen < 12 || pos+12+plen > len(data) {
				break
			}
			payload := data[pos+12 : pos+12+plen]
			if crc32.ChecksumIEEE(payload) != crc {
				break
			}
			seq := binary.BigEndian.Uint64(payload[0:8])
			count := int(binary.BigEndian.Uint32(payload[8:12]))
			p := 12
			ops := make([]Entry, 0, count)
			ok := true
			for i := 0; i < count; i++ {
				if p+13 > len(payload) {
					ok = false
					break
				}
				kl := int(binary.BigEndian.Uint32(payload[p : p+4]))
				vl := int(binary.BigEndian.Uint32(payload[p+4 : p+8]))
				ord := binary.BigEndian.Uint32(payload[p+8 : p+12])
				flags := payload[p+12]
				p += 13
				if p+kl+vl > len(payload) {
					ok = false
					break
				}
				key := string(payload[p : p+kl])
				p += kl
				val := append([]byte(nil), payload[p:p+vl]...)
				p += vl
				ops = append(ops, Entry{Key: key, Value: val, Timestamp: seq, Ordinal: ord, Deleted: flags&1 == 1})
			}
			if !ok || p != len(payload) {
				break
			}
			batches = append(batches, walBatch{Seq: seq, Ops: ops})
			pos += 12 + plen
			continue
		}
		// Legacy single-entry frame.
		if pos+4 > len(data) {
			break
		}
		crc := binary.BigEndian.Uint32(data[pos : pos+4])
		entry, consumed, err := decodeWALEntry(data[pos+4:])
		if err != nil || crc32.ChecksumIEEE(data[pos+4:pos+4+consumed]) != crc {
			break
		}
		batches = append(batches, walBatch{Seq: entry.Timestamp, Ops: []Entry{entry}})
		pos += 4 + consumed
	}
	return batches, int64(pos), nil
}

func (w *WAL) Replay() ([]Entry, error) {
	batches, _, err := w.ReplayBatches()
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, b := range batches {
		out = append(out, b.Ops...)
	}
	return out, nil
}

// TruncateTo drops a torn tail.
func (w *WAL) TruncateTo(n int64) error {
	if err := w.file.Truncate(n); err != nil {
		return err
	}
	if _, err := w.file.Seek(n, 0); err != nil {
		return err
	}
	return w.file.Sync()
}

func (w *WAL) Truncate() error { return w.TruncateTo(0) }
func (w *WAL) Close() error {
	if err := w.file.Sync(); err != nil {
		return err
	}
	return w.file.Close()
}
func (w *WAL) Size() (int64, error) { st, err := w.file.Stat(); return st.Size(), err }

func decodeWALEntry(data []byte) (Entry, int, error) {
	if len(data) < 17 {
		return Entry{}, 0, fmt.Errorf("WAL entry too short")
	}
	keyLen := int(binary.BigEndian.Uint32(data[0:4]))
	valueLen := int(binary.BigEndian.Uint32(data[4:8]))
	if 17+keyLen+valueLen > len(data) {
		return Entry{}, 0, fmt.Errorf("WAL entry truncated")
	}
	ts := binary.BigEndian.Uint64(data[8:16])
	flags := data[16]
	key := string(data[17 : 17+keyLen])
	value := append([]byte(nil), data[17+keyLen:17+keyLen+valueLen]...)
	return Entry{Key: key, Value: value, Timestamp: ts, Deleted: flags&1 == 1}, 17 + keyLen + valueLen, nil
}

package main

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
)

type WAL struct {
	file *os.File
	path string
}

func OpenWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("opening WAL: %w", err)
	}
	return &WAL{file: file, path: path}, nil
}

func (w *WAL) Append(entry Entry) error {
	encoded := encodeWALEntry(entry)
	n, err := w.file.Write(encoded)
	if err != nil {
		return fmt.Errorf("WAL write: %w", err)
	}
	if n != len(encoded) {
		return fmt.Errorf("WAL short write: %d of %d bytes", n, len(encoded))
	}
	return w.file.Sync()
}

func (w *WAL) Replay() ([]Entry, error) {
	data, err := os.ReadFile(w.path)
	if err != nil {
		return nil, fmt.Errorf("reading WAL: %w", err)
	}

	var entries []Entry
	pos := 0
	for pos < len(data) {
		if pos+4 > len(data) {
			break
		}
		expectedCRC := binary.BigEndian.Uint32(data[pos : pos+4])
		entry, consumed, err := decodeWALEntry(data[pos+4:])
		if err != nil {
			break
		}
		actualCRC := crc32.ChecksumIEEE(data[pos+4 : pos+4+consumed])
		if actualCRC != expectedCRC {
			break
		}
		entries = append(entries, entry)
		pos += 4 + consumed
	}
	return entries, nil
}

func (w *WAL) Truncate() error {
	if err := w.file.Truncate(0); err != nil {
		return fmt.Errorf("truncating WAL: %w", err)
	}
	if _, err := w.file.Seek(0, 0); err != nil {
		return fmt.Errorf("seeking WAL: %w", err)
	}
	return w.file.Sync()
}

func (w *WAL) Close() error {
	if err := w.file.Sync(); err != nil {
		return err
	}
	return w.file.Close()
}

func (w *WAL) Size() (int64, error) {
	stat, err := w.file.Stat()
	if err != nil {
		return 0, err
	}
	return stat.Size(), nil
}

func encodeWALEntry(e Entry) []byte {
	keyLen := len(e.Key)
	valueLen := len(e.Value)
	entrySize := 4 + 4 + 8 + 1 + keyLen + valueLen
	totalSize := 4 + entrySize

	buf := make([]byte, totalSize)
	pos := 4

	binary.BigEndian.PutUint32(buf[pos:], uint32(keyLen))
	pos += 4
	binary.BigEndian.PutUint32(buf[pos:], uint32(valueLen))
	pos += 4
	binary.BigEndian.PutUint64(buf[pos:], e.Timestamp)
	pos += 8
	var flags byte
	if e.Deleted {
		flags |= 1
	}
	buf[pos] = flags
	pos++
	copy(buf[pos:], []byte(e.Key))
	pos += keyLen
	copy(buf[pos:], e.Value)

	crc := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], crc)
	return buf
}

func decodeWALEntry(data []byte) (Entry, int, error) {
	if len(data) < 17 {
		return Entry{}, 0, fmt.Errorf("WAL entry too short: %d bytes", len(data))
	}
	pos := 0
	keyLen := int(binary.BigEndian.Uint32(data[pos : pos+4]))
	pos += 4
	valueLen := int(binary.BigEndian.Uint32(data[pos : pos+4]))
	pos += 4
	if pos+8+1+keyLen+valueLen > len(data) {
		return Entry{}, 0, fmt.Errorf("WAL entry truncated")
	}
	ts := binary.BigEndian.Uint64(data[pos : pos+8])
	pos += 8
	flags := data[pos]
	pos++
	key := string(data[pos : pos+keyLen])
	pos += keyLen
	value := make([]byte, valueLen)
	copy(value, data[pos:pos+valueLen])
	pos += valueLen
	return Entry{Key: key, Value: value, Timestamp: ts, Deleted: flags&1 == 1}, pos, nil
}

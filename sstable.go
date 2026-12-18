package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
)

const footerSize = 64
const magicNumber uint32 = 0x53535442   // legacy "SSTB"
const magicNumberV2 uint32 = 0x53535432 // "SST2" entries carry ordinal

type footerData struct {
	DataBlockOffset   uint64
	DataBlockSize     uint64
	BloomFilterOffset uint64
	BloomFilterSize   uint64
	IndexBlockOffset  uint64
	IndexBlockSize    uint64
	NumEntries        uint64
}

func (f *footerData) encode() []byte {
	buf := make([]byte, 56)
	binary.BigEndian.PutUint64(buf[0:8], f.DataBlockOffset)
	binary.BigEndian.PutUint64(buf[8:16], f.DataBlockSize)
	binary.BigEndian.PutUint64(buf[16:24], f.BloomFilterOffset)
	binary.BigEndian.PutUint64(buf[24:32], f.BloomFilterSize)
	binary.BigEndian.PutUint64(buf[32:40], f.IndexBlockOffset)
	binary.BigEndian.PutUint64(buf[40:48], f.IndexBlockSize)
	binary.BigEndian.PutUint64(buf[48:56], f.NumEntries)
	return buf
}

func decodeFooter(data []byte) *footerData {
	return &footerData{
		DataBlockOffset:   binary.BigEndian.Uint64(data[0:8]),
		DataBlockSize:     binary.BigEndian.Uint64(data[8:16]),
		BloomFilterOffset: binary.BigEndian.Uint64(data[16:24]),
		BloomFilterSize:   binary.BigEndian.Uint64(data[24:32]),
		IndexBlockOffset:  binary.BigEndian.Uint64(data[32:40]),
		IndexBlockSize:    binary.BigEndian.Uint64(data[40:48]),
		NumEntries:        binary.BigEndian.Uint64(data[48:56]),
	}
}

type indexEntry struct {
	Key    string
	Offset uint64
}

const indexInterval = 128

type SSTable struct {
	path    string
	version int
	cache   *blockCache
	file    *os.File
	footer  *footerData
	index   []indexEntry
	bloom   *BloomFilter
}

func WriteSSTable(path string, entries []Entry) error {
	entries = append([]Entry(nil), entries...)
	sort.Slice(entries, func(i, j int) bool { return lessEntry(entries[i], entries[j]) })
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("creating SSTable: %w", err)
	}
	defer file.Close()

	writer := bufio.NewWriter(file)
	dataBlockOffset := uint64(0)

	var indexEntries []indexEntry
	bf := NewBloomFilter(len(entries), 0.01)

	offset := uint64(0)
	for i, entry := range entries {
		if i%indexInterval == 0 {
			indexEntries = append(indexEntries, indexEntry{Key: entry.Key, Offset: offset})
		}
		bf.Add(entry.Key)
		encoded := encodeEntry(entry)
		n, err := writer.Write(encoded)
		if err != nil {
			return fmt.Errorf("writing entry %d: %w", i, err)
		}
		offset += uint64(n)
	}

	if err := writer.Flush(); err != nil {
		return fmt.Errorf("flushing data block: %w", err)
	}
	dataBlockSize := offset

	bloomOffset := dataBlockOffset + dataBlockSize
	bloomData := bf.Serialize()
	if _, err := file.Write(bloomData); err != nil {
		return fmt.Errorf("writing bloom filter: %w", err)
	}
	bloomSize := uint64(len(bloomData))

	indexOffset := bloomOffset + bloomSize
	indexData := encodeIndex(indexEntries)
	if _, err := file.Write(indexData); err != nil {
		return fmt.Errorf("writing index block: %w", err)
	}
	indexSize := uint64(len(indexData))

	footer := &footerData{
		DataBlockOffset:   dataBlockOffset,
		DataBlockSize:     dataBlockSize,
		BloomFilterOffset: bloomOffset,
		BloomFilterSize:   bloomSize,
		IndexBlockOffset:  indexOffset,
		IndexBlockSize:    indexSize,
		NumEntries:        uint64(len(entries)),
	}
	footerBytes := footer.encode()
	crc := crc32.ChecksumIEEE(footerBytes)

	finalBytes := make([]byte, 64)
	copy(finalBytes[0:56], footerBytes)
	binary.BigEndian.PutUint32(finalBytes[56:60], crc)
	binary.BigEndian.PutUint32(finalBytes[60:64], magicNumberV2)
	if _, err := file.Write(finalBytes); err != nil {
		return fmt.Errorf("writing footer: %w", err)
	}
	return file.Sync()
}

func OpenSSTable(path string) (*SSTable, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening SSTable: %w", err)
	}

	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("stat SSTable: %w", err)
	}
	fileSize := stat.Size()
	if fileSize < footerSize {
		file.Close()
		return nil, errors.New("SSTable file too small to contain a valid footer")
	}

	footerBuf := make([]byte, footerSize)
	if _, err := file.ReadAt(footerBuf, fileSize-footerSize); err != nil {
		file.Close()
		return nil, fmt.Errorf("reading footer: %w", err)
	}

	magic := binary.BigEndian.Uint32(footerBuf[60:64])
	version := 1
	if magic == magicNumberV2 {
		version = 2
	} else if magic != magicNumber {
		file.Close()
		return nil, fmt.Errorf("invalid SSTable magic: 0x%08X", magic)
	}

	expectedCRC := binary.BigEndian.Uint32(footerBuf[56:60])
	actualCRC := crc32.ChecksumIEEE(footerBuf[0:56])
	if expectedCRC != actualCRC {
		file.Close()
		return nil, fmt.Errorf("footer CRC mismatch: expected 0x%08X, got 0x%08X", expectedCRC, actualCRC)
	}

	footer := decodeFooter(footerBuf[0:56])

	indexData := make([]byte, footer.IndexBlockSize)
	if _, err := file.ReadAt(indexData, int64(footer.IndexBlockOffset)); err != nil {
		file.Close()
		return nil, fmt.Errorf("reading index block: %w", err)
	}
	index := decodeIndex(indexData)

	bloomData := make([]byte, footer.BloomFilterSize)
	if _, err := file.ReadAt(bloomData, int64(footer.BloomFilterOffset)); err != nil {
		file.Close()
		return nil, fmt.Errorf("reading bloom filter: %w", err)
	}
	bloom := DeserializeBloomFilter(bloomData)

	return &SSTable{path: path, version: version, file: file, footer: footer, index: index, bloom: bloom}, nil
}

func (s *SSTable) Get(key string) (Entry, bool) { return s.GetAt(key, ^uint64(0)) }
func (s *SSTable) GetAt(key string, seq uint64) (Entry, bool) {
	if len(s.index) == 0 {
		return Entry{}, false
	}
	if s.footer.DataBlockSize > 0 && !s.bloom.Contains(key) {
		return Entry{}, false
	}

	blockIdx := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].Key > key
	}) - 1
	if blockIdx < 0 {
		blockIdx = 0
	}

	startEntry := s.index[blockIdx]
	end := s.footer.DataBlockSize
	if blockIdx+1 < len(s.index) {
		end = s.index[blockIdx+1].Offset
	}
	reader := s.reader(startEntry.Offset, end-startEntry.Offset)
	for reader.Next() {
		entry := reader.Entry()
		if entry.Key == key && entry.Timestamp <= seq {
			return entry, true
		}
		if entry.Key > key {
			break
		}
	}
	return Entry{}, false
}

func (s *SSTable) Scan(startKey, endKey string) ([]Entry, error) {
	if len(s.index) == 0 {
		return nil, nil
	}

	blockIdx := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].Key > startKey
	}) - 1
	if blockIdx < 0 {
		blockIdx = 0
	}

	startOffset := s.index[blockIdx].Offset
	remainingBytes := s.footer.DataBlockSize - startOffset
	reader := s.reader(startOffset, remainingBytes)

	var result []Entry
	for reader.Next() {
		entry := reader.Entry()
		if entry.Key >= endKey {
			break
		}
		if entry.Key >= startKey {
			result = append(result, entry)
		}
	}
	return result, reader.Err()
}

func (s *SSTable) NumEntries() uint64 { return s.footer.NumEntries }
func (s *SSTable) Close() error       { return s.file.Close() }

// --- Entry serialization ---

func encodeEntry(e Entry) []byte {
	buf := make([]byte, 4+4+8+4+1+len(e.Key)+len(e.Value))
	pos := 0
	binary.BigEndian.PutUint32(buf[pos:], uint32(len(e.Key)))
	pos += 4
	binary.BigEndian.PutUint32(buf[pos:], uint32(len(e.Value)))
	pos += 4
	binary.BigEndian.PutUint64(buf[pos:], e.Timestamp)
	pos += 8
	binary.BigEndian.PutUint32(buf[pos:], e.Ordinal)
	pos += 4
	if e.Deleted {
		buf[pos] = 1
	}
	pos++
	copy(buf[pos:], e.Key)
	pos += len(e.Key)
	copy(buf[pos:], e.Value)
	return buf
}

type entryReader struct {
	version int
	data    []byte
	pos     int
	err     error
}

func newEntryReader(file *os.File, offset, length uint64) *entryReader {
	data := make([]byte, length)
	_, err := file.ReadAt(data, int64(offset))
	return &entryReader{data: data, err: err}
}

func (r *entryReader) Next() bool { return r.err == nil && r.pos < len(r.data) }

func (r *entryReader) Entry() Entry {
	keyLen := binary.BigEndian.Uint32(r.data[r.pos : r.pos+4])
	r.pos += 4
	valueLen := binary.BigEndian.Uint32(r.data[r.pos : r.pos+4])
	r.pos += 4
	ts := binary.BigEndian.Uint64(r.data[r.pos : r.pos+8])
	r.pos += 8
	var ord uint32
	if r.version >= 2 {
		ord = binary.BigEndian.Uint32(r.data[r.pos : r.pos+4])
		r.pos += 4
	}
	flags := r.data[r.pos]
	r.pos++
	key := string(r.data[r.pos : r.pos+int(keyLen)])
	r.pos += int(keyLen)
	value := make([]byte, valueLen)
	copy(value, r.data[r.pos:r.pos+int(valueLen)])
	r.pos += int(valueLen)
	return Entry{Key: key, Value: value, Timestamp: ts, Ordinal: ord, Deleted: flags&1 == 1}
}

func (r *entryReader) Err() error { return r.err }

// --- Index serialization ---

func encodeIndex(entries []indexEntry) []byte {
	totalSize := 0
	for _, e := range entries {
		totalSize += 4 + len(e.Key) + 8
	}
	buf := make([]byte, totalSize)
	pos := 0
	for _, e := range entries {
		binary.BigEndian.PutUint32(buf[pos:], uint32(len(e.Key)))
		pos += 4
		copy(buf[pos:], []byte(e.Key))
		pos += len(e.Key)
		binary.BigEndian.PutUint64(buf[pos:], e.Offset)
		pos += 8
	}
	return buf
}

func decodeIndex(data []byte) []indexEntry {
	var entries []indexEntry
	pos := 0
	for pos < len(data) {
		keyLen := binary.BigEndian.Uint32(data[pos : pos+4])
		pos += 4
		key := string(data[pos : pos+int(keyLen)])
		pos += int(keyLen)
		offset := binary.BigEndian.Uint64(data[pos : pos+8])
		pos += 8
		entries = append(entries, indexEntry{Key: key, Offset: offset})
	}
	return entries
}

func (s *SSTable) ScanAll() ([]Entry, error) {
	if s.footer.DataBlockSize == 0 {
		return nil, nil
	}
	r := s.reader(0, s.footer.DataBlockSize)
	var out []Entry
	for r.Next() {
		out = append(out, r.Entry())
	}
	return out, r.Err()
}
func (s *SSTable) reader(offset, length uint64) *entryReader {
	if s.cache != nil {
		if data, ok := s.cache.get(s.path, offset, length); ok {
			return &entryReader{data: data, version: s.version}
		}
	}
	r := newEntryReader(s.file, offset, length)
	r.version = s.version
	if s.cache != nil && r.err == nil {
		s.cache.put(s.path, offset, length, r.data)
	}
	return r
}

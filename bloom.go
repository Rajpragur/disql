package main

import (
	"encoding/binary"
	"math"
)

type BloomFilter struct {
	bits      []byte
	numHashes int
	numBits   int
}

func NewBloomFilter(n int, falsePositiveRate float64) *BloomFilter {
	ln2Sq := 0.4804530139182014
	ln2 := 0.6931471805599453
	negLnP := -math.Log(falsePositiveRate)

	m := int(float64(n) * negLnP / ln2Sq)
	if m < 64 {
		m = 64
	}

	k := int(float64(m) / float64(n) * ln2)
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}

	return &BloomFilter{bits: make([]byte, (m+7)/8), numHashes: k, numBits: m}
}

func NewBloomFilterEmpty(numHashes, numBits int, bits []byte) *BloomFilter {
	return &BloomFilter{bits: bits, numHashes: numHashes, numBits: numBits}
}

func (bf *BloomFilter) Add(key string) {
	h1, h2 := bf.baseHashes(key)
	for i := 0; i < bf.numHashes; i++ {
		bit := int((h1 + uint64(i)*h2) % uint64(bf.numBits))
		bf.bits[bit/8] |= 1 << (bit % 8)
	}
}

func (bf *BloomFilter) Contains(key string) bool {
	h1, h2 := bf.baseHashes(key)
	for i := 0; i < bf.numHashes; i++ {
		bit := int((h1 + uint64(i)*h2) % uint64(bf.numBits))
		if bf.bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func (bf *BloomFilter) baseHashes(key string) (uint64, uint64) {
	return hashFNV1a(key + "\x00"), hashFNV1a(key + "\x01")
}

func (bf *BloomFilter) Serialize() []byte {
	buf := make([]byte, 8+len(bf.bits))
	binary.BigEndian.PutUint32(buf[0:4], uint32(bf.numHashes))
	binary.BigEndian.PutUint32(buf[4:8], uint32(bf.numBits))
	copy(buf[8:], bf.bits)
	return buf
}

func DeserializeBloomFilter(data []byte) *BloomFilter {
	return NewBloomFilterEmpty(
		int(binary.BigEndian.Uint32(data[0:4])),
		int(binary.BigEndian.Uint32(data[4:8])),
		data[8:],
	)
}

func (bf *BloomFilter) Size() int { return 8 + len(bf.bits) }

const (
	fnvOffsetBasis uint64 = 14695981039346656037
	fnvPrime       uint64 = 1099511628211
)

func hashFNV1a(s string) uint64 {
	h := fnvOffsetBasis
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= fnvPrime
	}
	return h
}

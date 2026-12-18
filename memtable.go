package main

import (
	"fmt"
	"math/rand"
	"sync"
)

type Entry struct {
	Key       string
	Value     []byte
	Timestamp uint64 // commit sequence
	Ordinal   uint32
	Deleted   bool
}

// lessEntry orders internal keys: user key asc, seq desc, ordinal desc.
func lessEntry(a, b Entry) bool {
	if a.Key != b.Key {
		return a.Key < b.Key
	}
	if a.Timestamp != b.Timestamp {
		return a.Timestamp > b.Timestamp
	}
	return a.Ordinal > b.Ordinal
}
func sameVersion(a, b Entry) bool {
	return a.Key == b.Key && a.Timestamp == b.Timestamp && a.Ordinal == b.Ordinal
}

type skipListNode struct {
	entry   Entry
	forward []*skipListNode
}

func newSkipListNode(entry Entry, height int) *skipListNode {
	return &skipListNode{
		entry:   entry,
		forward: make([]*skipListNode, height),
	}
}

const maxLevel = 16
const probability = 0.5

func randomHeight() int {
	height := 1
	for height < maxLevel && rand.Float64() < probability {
		height++
	}
	return height
}

type Memtable struct {
	mu     sync.RWMutex
	head   *skipListNode
	level  int
	size   int
	frozen bool
}

func NewMemtable() *Memtable {
	head := newSkipListNode(Entry{}, maxLevel)
	return &Memtable{
		head:  head,
		level: 0,
	}
}

func (m *Memtable) Get(key string) (Entry, bool) { return m.GetAt(key, ^uint64(0)) }
func (m *Memtable) GetAt(key string, seq uint64) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.head
	for i := m.level; i >= 0; i-- {
		for current.forward[i] != nil && current.forward[i].entry.Key < key {
			current = current.forward[i]
		}
	}
	for c := current.forward[0]; c != nil && c.entry.Key == key; c = c.forward[0] {
		if c.entry.Timestamp <= seq {
			return c.entry, true
		}
	}
	return Entry{}, false
}

func (m *Memtable) Put(key string, value []byte, ts uint64) {
	m.insert(Entry{Key: key, Value: append([]byte(nil), value...), Timestamp: ts})
}
func (m *Memtable) PutEntry(e Entry) { m.insert(e) }
func (m *Memtable) insert(entry Entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.frozen {
		return
	}
	update := make([]*skipListNode, maxLevel)
	current := m.head
	for i := m.level; i >= 0; i-- {
		for current.forward[i] != nil && lessEntry(current.forward[i].entry, entry) {
			current = current.forward[i]
		}
		update[i] = current
	}
	cand := current.forward[0]
	if cand != nil && sameVersion(cand.entry, entry) {
		m.size -= len(cand.entry.Key) + len(cand.entry.Value)
		m.size += len(entry.Key) + len(entry.Value)
		cand.entry = entry
		return
	}
	height := randomHeight()
	node := newSkipListNode(entry, height)
	if height-1 > m.level {
		for i := m.level + 1; i < height; i++ {
			update[i] = m.head
		}
		m.level = height - 1
	}
	for i := 0; i < height; i++ {
		node.forward[i] = update[i].forward[i]
		update[i].forward[i] = node
	}
	m.size += len(entry.Key) + len(entry.Value)
}

func (m *Memtable) Delete(key string, ts uint64) {
	m.insert(Entry{Key: key, Timestamp: ts, Deleted: true})
}

func (m *Memtable) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

func (m *Memtable) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	count := 0
	current := m.head.forward[0]
	for current != nil {
		count++
		current = current.forward[0]
	}
	return count
}

func (m *Memtable) AllEntries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var result []Entry
	current := m.head.forward[0]
	for current != nil {
		result = append(result, current.entry)
		current = current.forward[0]
	}
	return result
}

func (m *Memtable) Freeze() bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.frozen {
		return false
	}
	if m.head.forward[0] == nil {
		return false
	}
	m.frozen = true
	return true
}

func (m *Memtable) IsFrozen() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.frozen
}

func (m *Memtable) RangeScan(startKey, endKey string) []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.head
	for i := m.level; i >= 0; i-- {
		for current.forward[i] != nil && current.forward[i].entry.Key < startKey {
			current = current.forward[i]
		}
	}
	current = current.forward[0]
	var result []Entry
	for current != nil && current.entry.Key < endKey {
		result = append(result, current.entry)
		current = current.forward[0]
	}
	return result
}

func (m *Memtable) String() string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	count := 0
	current := m.head.forward[0]
	for current != nil {
		count++
		current = current.forward[0]
	}

	return fmt.Sprintf("Memtable{entries: %d, size: %d bytes, level: %d, frozen: %v}",
		count, m.size, m.level, m.frozen)
}

func (m *Memtable) DebugLevels() string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var result string
	for i := m.level; i >= 0; i-- {
		result += fmt.Sprintf("Level %d: HEAD", i)
		current := m.head.forward[i]
		for current != nil {
			result += fmt.Sprintf(" → %s", current.entry.Key)
			current = current.forward[i]
		}
		result += " → NIL\n"
	}
	return result
}

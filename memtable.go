package main

import (
	"sync"
	"fmt"
	"math/rand"
)

type Entry struct {
	Key string
	Value []byte
	Timestamp uint64
	Deleted bool
}

type skipListNode struct {
	entry   Entry
	forward []*skipListNode
}

func newSkipListNode(entry Entry, height int) *skipListNode {
	return &skipListNode{
		entry: entry,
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
	mu sync.RWMutex
	head *skipListNode
	level int
	size int
	frozen bool
}

func NewMemtable() *Memtable {
	head := newSkipListNode(Entry{},maxLevel)
	return &Memtable{
		head: head,
		level: 0,
	}
}

func(m *Memtable) Get(key string) (Entry,bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.head
	for i := m.level ; i >= 0 ; i-- {
		for current.forward[i]!=nil && current.forward[i].entry.Key < key {
			current = current.forward[i]
		}
	}
	candidate := current.forward[0]
	if candidate != nil && candidate.entry.Key == key {
		return candidate.entry, true
	}
	return Entry{}, false
}

func(m* Memtable) Put(key string, value []byte , ts uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.frozen {
		return
	}
	entry := Entry{Key:key,Value:value,Timestamp:ts,Deleted:false}
	update := make([]*skipListNode, maxLevel)
	current := m.head
	for i := m.level ; i >= 0 ; i-- {
		for current.forward[i]!=nil && current.forward[i].entry.Key < key {
			current = current.forward[i]
		}
		update[i] = current
	}
	candidate := current.forward[0]
	if candidate != nil && candidate.entry.Key == key {
		old := candidate.entry
		m.size -= len(old.Key) + len(old.Value)
		m.size += len(key) + len(value)
		candidate.entry = entry
		return
	}
	height := randomHeight()
	newNode := newSkipListNode(entry,height)
	if height-1 > m.level {
		for i := m.level + 1; i < height; i++ {
			update[i] = m.head
		}
		m.level = height - 1 // Update the skip list's max level
	}
	for i := 0; i < height; i++ {
		newNode.forward[i] = update[i].forward[i]
		update[i].forward[i] = newNode
	}
	m.size += len(key) + len(value)
}

func (m* Memtable) Delete(key string, ts uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.frozen {
		return;
	}
	entry := Entry{Key: key, Timestamp: ts, Deleted: true}
	update := make([]*skipListNode, maxLevel)
	current := m.head

	for i := m.level; i >= 0; i-- {
		for current.forward[i] != nil && current.forward[i].entry.Key < key {
			current = current.forward[i]
		}
		update[i] = current
	}
	candidate := current.forward[0]
	if candidate != nil && candidate.entry.Key == key {
		old := candidate.entry
		m.size -= len(old.Key) + len(old.Value)
		m.size += len(key)
		candidate.entry = entry
		return
	}
	height := randomHeight()
	newNode := newSkipListNode(entry, height)
	if height-1 > m.level {
		for i := m.level + 1; i < height; i++ {
			update[i] = m.head
		}
		m.level = height - 1
	}
	for i := 0; i < height; i++ {
		newNode.forward[i] = update[i].forward[i]
		update[i].forward[i] = newNode
	}
	m.size += len(key)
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
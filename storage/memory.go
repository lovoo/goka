package storage

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/syndtr/goleveldb/leveldb/util"
)

type memiter struct {
	current int
	keys    []string
	storage map[string][]byte
}

func (i *memiter) exhausted() bool {
	return len(i.keys) <= i.current
}

func (i *memiter) Next() bool {
	i.current++
	if string(i.Key()) == offsetKey {
		i.current++
	}
	return !i.exhausted()
}

func (*memiter) Err() error {
	return nil
}

func (i *memiter) Key() []byte {
	if i.exhausted() {
		return nil
	}

	return []byte(i.keys[i.current])
}

func (i *memiter) Value() ([]byte, error) {
	if i.exhausted() {
		return nil, nil
	}

	return i.storage[i.keys[i.current]], nil
}

func (i *memiter) Release() {
	// mark the iterator as exhausted
	i.current = len(i.keys)
}

func (i *memiter) Seek(key []byte) bool {
	if i.exhausted() {
		return false
	}

	if i.current < 0 && !i.Next() {
		return false
	}

	for i.current < len(i.keys) {
		if strings.HasPrefix(i.keys[i.current], string(key)) {
			break
		}
		i.current++
	}
	return !i.exhausted()
}

type memory struct {
	sync.RWMutex
	storage   map[string][]byte
	offset    *int64
	recovered bool

	// gen counts changes to the set of keys: a write that adds or removes
	// a key increments it. It is read and written only under the lock, so
	// two reads under the lock that see the same gen see the same keys.
	gen uint64

	// sorted caches the keys in order, as they were at generation
	// sorted.gen. It is current only while sorted.gen equals gen. Its
	// slice is shared by iterators and is never modified.
	sorted atomic.Pointer[sortedKeys]
}

// sortedKeys is the store's keys, sorted, at one generation.
type sortedKeys struct {
	gen  uint64
	keys []string
}

// NewMemory returns a new in-memory storage.
func NewMemory() Storage {
	return &memory{
		storage:   make(map[string][]byte),
		recovered: false,
	}
}

func (m *memory) Has(key string) (bool, error) {
	m.RLock()
	defer m.RUnlock()

	_, has := m.storage[key]
	return has, nil
}

func (m *memory) Get(key string) ([]byte, error) {
	m.RLock()
	defer m.RUnlock()

	value := m.storage[key]
	return value, nil
}

func (m *memory) Set(key string, value []byte) error {
	m.Lock()
	defer m.Unlock()
	if value == nil {
		return fmt.Errorf("cannot write nil value")
	}
	if _, exists := m.storage[key]; !exists {
		m.gen++
	}
	m.storage[key] = value
	return nil
}

func (m *memory) Delete(key string) error {
	m.Lock()
	defer m.Unlock()
	if _, exists := m.storage[key]; exists {
		delete(m.storage, key)
		m.gen++
	}
	return nil
}

// Returns an interator on a snapshot of the storage. It's safe to modify
// the storage while using this iterator, but it won't be aware of such changes.
// The iterator is not concurrency-safe, but multiple iterators can
// be used concurrently.
func (m *memory) Iterator() (Iterator, error) {
	m.RLock()
	storage := make(map[string][]byte, len(m.storage))
	maps.Copy(storage, m.storage)
	gen := m.gen
	cached := m.sorted.Load()
	m.RUnlock()

	if cached != nil && cached.gen == gen {
		return &memiter{-1, cached.keys, storage}, nil
	}

	// Sort the snapshot's keys after releasing the lock: the snapshot is
	// this iterator's own, and writers need not wait for the sort.
	keys := slices.Sorted(maps.Keys(storage))
	m.cacheSorted(gen, keys)
	return &memiter{-1, keys, storage}, nil
}

// cacheSorted offers keys, the store's sorted keys at generation gen, as
// the cache. It keeps whichever of the cached and offered keys is newer,
// so a slow sort never replaces a newer one. An offer older than the
// store's current generation may still be kept, but is never used, since
// readers use the cache only when its generation is current.
func (m *memory) cacheSorted(gen uint64, keys []string) {
	offer := &sortedKeys{gen: gen, keys: keys}
	for {
		cached := m.sorted.Load()
		if cached != nil && cached.gen >= gen {
			return
		}
		if m.sorted.CompareAndSwap(cached, offer) {
			return
		}
	}
}

// Returns an interator on a snapshot of the storage within the specified range of keys.
// It's safe to modify the storage while using this iterator, but it won't be aware of such changes.
// The iterator is not concurrency-safe, but multiple iterators can
// be used concurrently.
func (m *memory) IteratorWithRange(start, limit []byte) (Iterator, error) {
	keys := []string{} // using slice as keys has an unknown size
	if len(limit) == 0 {
		limit = util.BytesPrefix(start).Limit
	}
	m.RLock()
	if cached := m.sorted.Load(); cached != nil && cached.gen == m.gen {
		// The cached keys are current: find the range by binary search
		// and copy only its values.
		lo := sort.Search(len(cached.keys), func(i int) bool {
			return cached.keys[i] >= string(start)
		})
		hi := lo + sort.Search(len(cached.keys)-lo, func(i int) bool {
			return cached.keys[lo+i] > string(limit)
		})
		inRange := cached.keys[lo:hi:hi]
		storage := make(map[string][]byte, len(inRange))
		for _, k := range inRange {
			storage[k] = m.storage[k]
		}
		m.RUnlock()
		return &memiter{-1, inRange, storage}, nil
	}
	storage := make(map[string][]byte)
	for k, v := range m.storage {
		if bytes.Compare([]byte(k), start) > -1 && bytes.Compare([]byte(k), limit) < 1 {
			keys = append(keys, k)
			storage[k] = v
		}
	}
	m.RUnlock()

	// As in Iterator, sort outside the lock.
	slices.Sort(keys)

	return &memiter{-1, keys, storage}, nil
}

func (m *memory) MarkRecovered() error {
	return nil
}

func (m *memory) Recovered() bool {
	return m.recovered
}

func (m *memory) SetOffset(offset int64) error {
	m.Lock()
	defer m.Unlock()
	m.offset = &offset
	return nil
}

func (m *memory) GetOffset(defValue int64) (int64, error) {
	m.RLock()
	defer m.RUnlock()
	if m.offset == nil {
		return defValue, nil
	}

	return *m.offset, nil
}

func (m *memory) Open() error {
	return nil
}

func (m *memory) Close() error {
	return nil
}

package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
)

// Item is one live key and its value, as a SCAN returns it.
type Item struct {
	Key   string
	Value []byte
}

// Model is the logical state of the database: an ordered map from key to
// value bytes, with no tombstones and no sequence numbers. Go has no
// ordered map, so keys is kept sorted next to values. Not safe for
// concurrent use; a scenario drives it from one goroutine.
type Model struct {
	keys   []string          // sorted by compareKeys, one per present key
	values map[string][]byte // never nil for a present key
}

// New returns an empty model.
func New() *Model {
	return &Model{keys: make([]string, 0), values: make(map[string][]byte)}
}

// compareKeys orders keys as unsigned bytes (spec §4). It is written here
// and not taken from internal/record, so a wrong production order cannot
// hide in the oracle (spec §28.3).
func compareKeys(a, b string) int {
	return bytes.Compare([]byte(a), []byte(b))
}

// Put stores a copy of value under key. A nil or empty value is the empty
// value, present and distinct from an absent key (spec §28.3).
func (m *Model) Put(key string, value []byte) {
	if _, ok := m.values[key]; !ok {
		i, _ := slices.BinarySearchFunc(m.keys, key, compareKeys)
		m.keys = slices.Insert(m.keys, i, key)
	}
	m.values[key] = copyValue(value)
}

// Delete removes key from the model, whether it is present or not. The
// engine keeps a tombstone; the logical state has no key (spec §28.3).
func (m *Model) Delete(key string) {
	if _, ok := m.values[key]; !ok {
		return
	}
	delete(m.values, key)
	i, _ := slices.BinarySearchFunc(m.keys, key, compareKeys)
	m.keys = slices.Delete(m.keys, i, i+1)
}

// Get returns a copy of the value of key and whether key is present.
// Presence is ok, never the value being nil or empty (CLAUDE.md §10-B15).
func (m *Model) Get(key string) ([]byte, bool) {
	v, ok := m.values[key]
	if !ok {
		return nil, false
	}
	return copyValue(v), true
}

// Scan returns the live keys in [start, end) in byte order, at most limit
// of them. Deleted keys are not in the model, so the limit counts only
// live keys. start < end and limit >= 1 are the caller's duty: an invalid
// SCAN is a 400 from the API and never reaches the model, so Scan panics.
func (m *Model) Scan(start, end string, limit int) []Item {
	if limit < 1 || compareKeys(start, end) >= 0 {
		panic(fmt.Sprintf("model: invalid scan [%q,%q) limit %d", start, end, limit))
	}
	items := make([]Item, 0)
	i, _ := slices.BinarySearchFunc(m.keys, start, compareKeys)
	for ; i < len(m.keys) && len(items) < limit; i++ {
		k := m.keys[i]
		if compareKeys(k, end) >= 0 {
			break
		}
		items = append(items, Item{Key: k, Value: copyValue(m.values[k])})
	}
	return items
}

// Digest identifies the logical state: hex SHA-256 over the entries in key
// order, each as key length (u16), key, value length (u32), value, big
// endian. The lengths keep entry and key/value boundaries apart, and an
// empty value adds an entry, so it differs from an absent key. Equal
// states give equal digests whatever operations led to them.
func (m *Model) Digest() string {
	h := sha256.New()
	var n [4]byte
	for _, k := range m.keys {
		v := m.values[k]
		binary.BigEndian.PutUint16(n[:2], uint16(len(k)))
		h.Write(n[:2])
		h.Write([]byte(k))
		binary.BigEndian.PutUint32(n[:], uint32(len(v)))
		h.Write(n[:])
		h.Write(v)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// copyValue is a defensive copy that keeps an empty value non-nil
// (bytes.Clone and append([]byte(nil), v...) turn it into nil).
func copyValue(v []byte) []byte {
	out := make([]byte, len(v))
	copy(out, v)
	return out
}

package dscan

import (
	"bytes"
	"container/heap"
	"fmt"
)

// duplicateKeyError znači da su dve particije vratile isti ključ (CP2 §25.1
// korak 8); nikad se ne bira jedan.
type duplicateKeyError struct {
	key        []byte
	partitions []uint32
}

func (e *duplicateKeyError) Error() string {
	return fmt.Sprintf("dscan: key %q returned by partitions %v", e.key, e.partitions)
}

// cursor je položaj u jednom proverenom rezultatu particije.
type cursor struct {
	partition uint32
	items     []Item
	pos       int
}

func (c *cursor) key() []byte { return c.items[c.pos].Key }

type mergeHeap []*cursor

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if c := bytes.Compare(h[i].key(), h[j].key()); c != 0 {
		return c < 0
	}
	return h[i].partition < h[j].partition
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(v any)   { *h = append(*h, v.(*cursor)) }
func (h *mergeHeap) Pop() any {
	old := *h
	c := old[len(old)-1]
	*h = old[:len(old)-1]
	return c
}

// merge spaja 16 lokalno uređenih rezultata k-strukim spajanjem po
// dekodiranim bajtovima ključa (CP2 §25.1 korak 7) i vraća prvih limit
// stavki. Svaki rezultat je već proveren (strogo rastući, u granicama), pa
// isti ključ na vrhu dva kursora znači dve particije i to je greška, ne
// izbor (korak 8). Pregleda najviše 16 × limit kandidata i drži jednu
// tekuću stavku po kursoru (CP2 §25.5).
func merge(results []*Result, limit int) ([]Item, error) {
	h := make(mergeHeap, 0, len(results))
	for _, r := range results {
		if len(r.Items) > 0 {
			h = append(h, &cursor{partition: r.PartitionID, items: r.Items})
		}
	}
	heap.Init(&h)
	out := make([]Item, 0, limit)
	for h.Len() > 0 && len(out) < limit {
		c := heap.Pop(&h).(*cursor)
		if h.Len() > 0 && bytes.Equal(h[0].key(), c.key()) {
			return nil, &duplicateKeyError{key: c.key(), partitions: sortedUint32([]uint32{c.partition, h[0].partition})}
		}
		out = append(out, c.items[c.pos])
		c.pos++
		if c.pos < len(c.items) {
			heap.Push(&h, c)
		}
	}
	return out, nil
}

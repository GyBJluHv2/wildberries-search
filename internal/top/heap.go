package top

import (
	"container/heap"
	"sort"
)

type minHeap []Item

func (h minHeap) Len() int { return len(h) }

func (h minHeap) Less(i, j int) bool {
	if h[i].Count != h[j].Count {
		return h[i].Count < h[j].Count
	}
	return h[i].Query > h[j].Query
}

func (h minHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *minHeap) Push(x any) {
	*h = append(*h, x.(Item))
}

func (h *minHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

func Build(freq map[string]uint64, limit int) []Item {
	if limit <= 0 || len(freq) == 0 {
		return []Item{}
	}

	h := make(minHeap, 0, limit)
	for query, count := range freq {
		if count == 0 {
			continue
		}
		item := Item{Query: query, Count: count}
		if h.Len() < limit {
			heap.Push(&h, item)
			continue
		}
		if better(item, h[0]) {
			heap.Pop(&h)
			heap.Push(&h, item)
		}
	}

	out := make([]Item, len(h))
	copy(out, h)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Query < out[j].Query
	})
	return out
}

func better(a, b Item) bool {
	if a.Count != b.Count {
		return a.Count > b.Count
	}
	return a.Query < b.Query
}

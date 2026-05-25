package stoplist

import (
	"sync/atomic"

	"github.com/hse-go/wildberries-search-now/internal/normalize"
)

type List struct {
	words atomic.Pointer[map[string]bool]
}

func New(words ...string) *List {
	m := make(map[string]bool, len(words))
	for _, word := range words {
		word = normalize.Query(word)
		if word != "" {
			m[word] = true
		}
	}
	l := &List{}
	l.words.Store(&m)
	return l
}

func (l *List) Contains(word string) bool {
	m := l.words.Load()
	if m == nil {
		return false
	}
	return (*m)[normalize.Query(word)]
}

func (l *List) Add(word string) {
	word = normalize.Query(word)
	if word == "" {
		return
	}
	for {
		oldPtr := l.words.Load()
		next := clone(oldPtr)
		next[word] = true
		if l.words.CompareAndSwap(oldPtr, &next) {
			return
		}
	}
}

func (l *List) Remove(word string) {
	word = normalize.Query(word)
	if word == "" {
		return
	}
	for {
		oldPtr := l.words.Load()
		next := clone(oldPtr)
		delete(next, word)
		if l.words.CompareAndSwap(oldPtr, &next) {
			return
		}
	}
}

func (l *List) Snapshot() map[string]bool {
	oldPtr := l.words.Load()
	old := map[string]bool(nil)
	if oldPtr != nil {
		old = *oldPtr
	}
	next := make(map[string]bool, len(old))
	for word, blocked := range old {
		next[word] = blocked
	}
	return next
}

func clone(oldPtr *map[string]bool) map[string]bool {
	if oldPtr == nil {
		return map[string]bool{}
	}
	old := *oldPtr
	next := make(map[string]bool, len(old)+1)
	for word, blocked := range old {
		next[word] = blocked
	}
	return next
}

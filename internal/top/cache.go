package top

import "sync/atomic"

type Cache struct {
	value atomic.Value
}

func NewCache() *Cache {
	c := &Cache{}
	c.Store([]Item{})
	return c
}

func (c *Cache) Store(items []Item) {
	c.value.Store(items)
}

func (c *Cache) Load() []Item {
	return c.value.Load().([]Item)
}

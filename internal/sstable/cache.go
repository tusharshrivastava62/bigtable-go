package sstable

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// BlockCache keeps recently read data blocks in memory, shared by every
// SSTable that was opened with it. It is the Block Cache of Section 6
// ("Caching for read performance"): reads of data near data that was read
// recently skip the disk. Capacity counts block bytes; a block is kept after
// its SSTable is closed until newer blocks push it out.
//
// A cached block is shared, so nothing may modify the bytes an iterator returns.
type BlockCache struct {
	shards [cacheShards]cacheShard
	nextID atomic.Uint64

	Hits, Misses atomic.Int64
}

const cacheShards = 16

type cacheShard struct {
	mu    sync.Mutex
	cap   int64
	used  int64
	lru   *list.List // front is most recent
	items map[blockKey]*list.Element
}

type blockKey struct {
	file  uint64
	index int
}

type cacheEntry struct {
	key  blockKey
	data []byte
}

// NewBlockCache returns a cache that holds about capacity bytes of blocks.
func NewBlockCache(capacity int64) *BlockCache {
	c := &BlockCache{}
	for i := range c.shards {
		c.shards[i] = cacheShard{cap: capacity / cacheShards, lru: list.New(), items: map[blockKey]*list.Element{}}
	}
	return c
}

func (c *BlockCache) shard(k blockKey) *cacheShard {
	h := k.file*0x9e3779b97f4a7c15 + uint64(k.index)*0xc2b2ae3d27d4eb4f
	return &c.shards[(h>>32)%cacheShards]
}

func (c *BlockCache) get(k blockKey) ([]byte, bool) {
	s := c.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.items[k]; ok {
		s.lru.MoveToFront(e)
		c.Hits.Add(1)
		return e.Value.(*cacheEntry).data, true
	}
	c.Misses.Add(1)
	return nil, false
}

func (c *BlockCache) put(k blockKey, data []byte) {
	s := c.shard(k)
	if int64(len(data)) > s.cap {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[k]; ok {
		return
	}
	s.items[k] = s.lru.PushFront(&cacheEntry{key: k, data: data})
	s.used += int64(len(data))
	for s.used > s.cap {
		e := s.lru.Back()
		ce := e.Value.(*cacheEntry)
		s.lru.Remove(e)
		delete(s.items, ce.key)
		s.used -= int64(len(ce.data))
	}
}

// Bytes returns the bytes of blocks currently held.
func (c *BlockCache) Bytes() int64 {
	var n int64
	for i := range c.shards {
		c.shards[i].mu.Lock()
		n += c.shards[i].used
		c.shards[i].mu.Unlock()
	}
	return n
}

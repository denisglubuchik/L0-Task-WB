package cache

import (
	"fmt"
	"sync"

	"go.uber.org/zap"
)

type LRUCache struct {
	logger   *zap.SugaredLogger
	capacity int
	items    map[string]*Node
	head     *Node
	tail     *Node
	mu       sync.RWMutex
}

type Node struct {
	key   string
	value any
	prev  *Node
	next  *Node
}

func NewLRU(logger *zap.SugaredLogger, capacity int) (*LRUCache, error) {
	if capacity <= 0 {
		return nil, fmt.Errorf("Cache capacity must be greater than zero")
	}
	return &LRUCache{
		logger:   logger,
		capacity: capacity,
		items:    make(map[string]*Node),
	}, nil
}

func (cache *LRUCache) Get(key string) (any, bool) {
	cache.mu.RLock()
	node, ok := cache.items[key]
	cache.mu.RUnlock()

	if !ok {
		cache.logger.Debugw("Cache miss", "key", key)
		return nil, false
	}

	cache.mu.Lock()
	cache.removeNode(node)
	cache.moveToHead(node)
	cache.mu.Unlock()

	cache.logger.Debugw("Cache hit", "key", key)
	return node.value, true
}

func (cache *LRUCache) Add(key string, value any) {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	node, ok := cache.items[key]
	if ok {
		node.value = value
		cache.removeNode(node)
		cache.moveToHead(node)
		cache.logger.Debugw("Cache updated", "key", key)
		return
	}
	newNode := &Node{key: key, value: value}
	cache.items[key] = newNode
	cache.moveToHead(newNode)
	cache.logger.Debugw("Cache added new item", "key", key)

	if len(cache.items) > cache.capacity {
		delete(cache.items, cache.tail.key)
		cache.removeNode(cache.tail)
	}
}

func (cache *LRUCache) List() ([]string, error) {
	cache.mu.RLock()
	defer cache.mu.RUnlock()

	if len(cache.items) == 0 {
		cache.logger.Warn("Cache is empty")
		return nil, fmt.Errorf("cache is empty")
	}
	result := make([]string, 0, len(cache.items))
	for k, _ := range cache.items {
		result = append(result, k)
	}
	return result, nil
}

func (cache *LRUCache) removeNode(node *Node) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		cache.head = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		cache.tail = node.prev
	}
	node.prev = nil
	node.next = nil
}

func (cache *LRUCache) moveToHead(node *Node) {
	node.prev = nil
	node.next = cache.head
	if cache.head != nil {
		cache.head.prev = node
	}
	cache.head = node
	if cache.tail == nil {
		cache.tail = node
	}
}

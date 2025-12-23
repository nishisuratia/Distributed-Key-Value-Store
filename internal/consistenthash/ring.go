package consistenthash

import (
	"crypto/sha256"
	"fmt"
	"sort"
	"sync"
)

// Ring implements consistent hashing for sharding
type Ring struct {
	mu          sync.RWMutex
	hashFunc    func([]byte) uint64
	replicas    int
	keys        []uint64 // sorted list of hash keys
	hashMap     map[uint64]string // hash key -> node ID
	nodeSet     map[string]bool   // set of all nodes
}

// NewRing creates a new consistent hash ring
func NewRing(replicas int) *Ring {
	return &Ring{
		hashFunc: hashSHA256,
		replicas: replicas,
		keys:     make([]uint64, 0),
		hashMap:  make(map[uint64]string),
		nodeSet:  make(map[string]bool),
	}
}

// Add adds a node to the ring
func (r *Ring) Add(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.nodeSet[nodeID] {
		return // already exists
	}

	r.nodeSet[nodeID] = true
	for i := 0; i < r.replicas; i++ {
		hash := r.hashFunc([]byte(fmt.Sprintf("%s:%d", nodeID, i)))
		r.keys = append(r.keys, hash)
		r.hashMap[hash] = nodeID
	}
	sort.Slice(r.keys, func(i, j int) bool {
		return r.keys[i] < r.keys[j]
	})
}

// Remove removes a node from the ring
func (r *Ring) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.nodeSet[nodeID] {
		return // doesn't exist
	}

	delete(r.nodeSet, nodeID)
	newKeys := make([]uint64, 0, len(r.keys))
	for _, hash := range r.keys {
		if r.hashMap[hash] != nodeID {
			newKeys = append(newKeys, hash)
		} else {
			delete(r.hashMap, hash)
		}
	}
	r.keys = newKeys
}

// Get returns the node responsible for a given key
func (r *Ring) Get(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.keys) == 0 {
		return ""
	}

	hash := r.hashFunc([]byte(key))
	idx := sort.Search(len(r.keys), func(i int) bool {
		return r.keys[i] >= hash
	})

	if idx == len(r.keys) {
		idx = 0 // wrap around
	}

	return r.hashMap[r.keys[idx]]
}

// GetN returns N nodes responsible for a key (for replication)
func (r *Ring) GetN(key string, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.keys) == 0 {
		return []string{}
	}

	hash := r.hashFunc([]byte(key))
	idx := sort.Search(len(r.keys), func(i int) bool {
		return r.keys[i] >= hash
	})

	if idx == len(r.keys) {
		idx = 0
	}

	nodes := make([]string, 0, n)
	seen := make(map[string]bool)
	
	for i := 0; i < len(r.keys) && len(nodes) < n; i++ {
		nodeID := r.hashMap[r.keys[idx]]
		if !seen[nodeID] {
			nodes = append(nodes, nodeID)
			seen[nodeID] = true
		}
		idx = (idx + 1) % len(r.keys)
	}

	return nodes
}

// Nodes returns all nodes in the ring
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]string, 0, len(r.nodeSet))
	for nodeID := range r.nodeSet {
		nodes = append(nodes, nodeID)
	}
	return nodes
}

// hashSHA256 computes SHA256 hash and returns first 8 bytes as uint64
func hashSHA256(data []byte) uint64 {
	hash := sha256.Sum256(data)
	var result uint64
	for i := 0; i < 8; i++ {
		result = result<<8 | uint64(hash[i])
	}
	return result
}


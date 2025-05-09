// triarch-core/internal/registry/registry.go
package registry

import (
	"fmt"
	"sync"
)

// NodeInfo represents information about a registered node
type NodeInfo struct {
	ID      string
	Address string
}

// NodeRegistry stores registered nodes in memory
type NodeRegistry struct {
	nodes map[string]NodeInfo
	mu    sync.RWMutex
}

// NewNodeRegistry initializes a new NodeRegistry
func NewNodeRegistry() *NodeRegistry {
	return &NodeRegistry{
		nodes: make(map[string]NodeInfo),
	}
}

// RegisterNode adds a new node to the registry
func (r *NodeRegistry) RegisterNode(id string, address string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.nodes[id] = NodeInfo{
		ID:      id,
		Address: address,
	}
	fmt.Printf("[NodeRegistry] Node registered: ID=%s, Address=%s\n", id, address)
}

// ListNodes returns all registered nodes
func (r *NodeRegistry) ListNodes() []NodeInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := []NodeInfo{}
	for _, node := range r.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

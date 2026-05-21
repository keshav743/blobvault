package noderegistry

import (
	"sync"

	"github.com/blobvault/internal/types"
)

type Registry struct {
	mu    sync.RWMutex
	nodes map[string]types.Node
}

func New() *Registry {
	return &Registry{
		nodes: make(map[string]types.Node),
	}
}

func NewRegistry() *Registry {
	return &Registry{
		nodes: make(map[string]types.Node),
	}
}

func (r *Registry) Add(node types.Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[node.ID] = node
}

func (r *Registry) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.nodes, nodeID)
}

func (r *Registry) Get(nodeID string) (types.Node, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[nodeID]
	return n, ok
}

func (r *Registry) GetAll() []types.Node {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]types.Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		result = append(result, n)
	}
	return result
}

func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

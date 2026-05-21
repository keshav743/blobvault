package chunkplacement

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync"

	"github.com/blobvault/internal/types"
	"github.com/blobvault/obsidian/config"
)

// virtualNode represents a position on the consistent hash ring
// Single granite server is hashed onto different positions in the ring to
// spread placement evenly.
type virtualNode struct {
	hash   uint32
	nodeID string
}

type ChunkPlacement struct {
	mu           sync.RWMutex
	vnodes       []virtualNode
	nodes        map[string]types.Node
	virtualNodes int
}

func NewProvider(cfg config.Config) *ChunkPlacement {
	return &ChunkPlacement{
		nodes:        make(map[string]types.Node),
		virtualNodes: cfg.VNodesPerGraniteServer,
	}
}

func (cp *ChunkPlacement) AddNode(node types.Node) {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	// handle re-registration — remove old vnodes first
	if _, exists := cp.nodes[node.ID]; exists {
		cp.removeVNodes(node.ID)
	}

	cp.nodes[node.ID] = node
	for i := 0; i < cp.virtualNodes; i++ {
		key := fmt.Sprintf("%s:%d", node.ID, i)
		cp.vnodes = append(cp.vnodes, virtualNode{
			hash:   hashKey(key),
			nodeID: node.ID,
		})
	}

	// Sort everytime we add a node, for us to search using BS
	// while selecting the nodes.
	sort.Slice(cp.vnodes, func(i, j int) bool {
		return cp.vnodes[i].hash < cp.vnodes[j].hash
	})
}

func (cp *ChunkPlacement) RemoveNode(nodeID string) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	delete(cp.nodes, nodeID)
	cp.removeVNodes(nodeID)
}

func (cp *ChunkPlacement) GetPlacement(key string, rf int) ([]types.Node, error) {
	cp.mu.RLock()
	defer cp.mu.RUnlock()

	if len(cp.nodes) == 0 {
		return nil, fmt.Errorf("placement ring is empty")
	}

	hash := hashKey(key)
	idx := sort.Search(len(cp.vnodes), func(i int) bool {
		return cp.vnodes[i].hash >= hash
	})
	if idx == len(cp.vnodes) {
		idx = 0
	}

	var result []types.Node
	seenNodes := make(map[string]bool)
	seenZones := make(map[string]bool)
	checked := 0

	for len(result) < rf && checked < len(cp.vnodes) {
		vn := cp.vnodes[idx%len(cp.vnodes)]
		node := cp.nodes[vn.nodeID]

		// first node encountered in each new zone wins
		if !seenNodes[node.ID] && !seenZones[node.Zone] {
			result = append(result, node)
			seenNodes[node.ID] = true
			seenZones[node.Zone] = true
		}

		idx++
		checked++
	}

	if len(result) < rf {
		return nil, fmt.Errorf("cannot place chunk: need %d zones, only found %d (available zones: %d)", rf, len(result), len(result))
	}

	return result, nil
}

func (cp *ChunkPlacement) NodeCount() int {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	return len(cp.nodes)
}

// removeVNodes removes all virtual nodes for a nodeID
func (cp *ChunkPlacement) removeVNodes(nodeID string) {
	filtered := cp.vnodes[:0]
	for _, vn := range cp.vnodes {
		if vn.nodeID != nodeID {
			filtered = append(filtered, vn)
		}
	}
	cp.vnodes = filtered
}

func hashKey(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32()
}

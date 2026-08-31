package database

import (
	"encoding/json"
	"errors"
)

var ErrPQEmpty = errors.New("priority queue is empty")

// PQNode represents an element in the Priority Queue.
type PQNode struct {
	Priority float64 `json:"priority"`
	Member   string  `json:"member"`
}

// PriorityQueue represents a min-heap.
type PriorityQueue struct {
	nodes []PQNode
}

// NewPriorityQueue creates an empty priority queue.
func NewPriorityQueue() *PriorityQueue {
	return &PriorityQueue{
		nodes: make([]PQNode, 0),
	}
}

// Push adds an element to the priority queue.
func (pq *PriorityQueue) Push(priority float64, member string) {
	node := PQNode{
		Priority: priority,
		Member:   member,
	}
	pq.nodes = append(pq.nodes, node)
	pq.up(len(pq.nodes) - 1)
}

// Pop removes and returns the element with the lowest priority.
func (pq *PriorityQueue) Pop() (PQNode, error) {
	n := len(pq.nodes) - 1
	if n < 0 {
		return PQNode{}, ErrPQEmpty
	}
	
	pq.swap(0, n)
	popped := pq.nodes[n]
	pq.nodes = pq.nodes[:n]
	
	if n > 0 {
		pq.down(0, n)
	}
	
	return popped, nil
}

// Len returns the number of elements in the queue.
func (pq *PriorityQueue) Len() int {
	return len(pq.nodes)
}

func (pq *PriorityQueue) swap(i, j int) {
	pq.nodes[i], pq.nodes[j] = pq.nodes[j], pq.nodes[i]
}

func (pq *PriorityQueue) less(i, j int) bool {
	// Min-heap: return true if element i has lower priority than element j
	if pq.nodes[i].Priority == pq.nodes[j].Priority {
		// Tie-breaker: lexicographical order of members to guarantee deterministic structure
		return pq.nodes[i].Member < pq.nodes[j].Member
	}
	return pq.nodes[i].Priority < pq.nodes[j].Priority
}

func (pq *PriorityQueue) up(j int) {
	for {
		i := (j - 1) / 2 // parent
		if i == j || !pq.less(j, i) {
			break
		}
		pq.swap(i, j)
		j = i
	}
}

func (pq *PriorityQueue) down(i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 { // j1 < 0 after int overflow
			break
		}
		j := j1 // left child
		if j2 := j1 + 1; j2 < n && pq.less(j2, j1) {
			j = j2 // right child
		}
		if !pq.less(j, i) {
			break
		}
		pq.swap(i, j)
		i = j
	}
	return i > i0
}

// MemorySize calculates approximate memory footprint.
func (pq *PriorityQueue) MemorySize() int {
	size := 24 // slice header
	for _, node := range pq.nodes {
		size += 24 + len(node.Member) // string struct + string bytes + float64
	}
	size += (cap(pq.nodes) - len(pq.nodes)) * 24 // unused capacity
	return size
}

// MarshalJSON customizes JSON serialization by outputting the underlying array.
func (pq *PriorityQueue) MarshalJSON() ([]byte, error) {
	return json.Marshal(pq.nodes)
}

// UnmarshalJSON customizes JSON deserialization.
func (pq *PriorityQueue) UnmarshalJSON(data []byte) error {
	var nodes []PQNode
	if err := json.Unmarshal(data, &nodes); err != nil {
		return err
	}
	pq.nodes = nodes
	// Re-establish heap invariant in case JSON was modified manually
	n := len(pq.nodes)
	for i := n/2 - 1; i >= 0; i-- {
		pq.down(i, n)
	}
	return nil
}

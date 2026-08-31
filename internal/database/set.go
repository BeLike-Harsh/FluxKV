package database

import (
	"encoding/json"
	"math/rand"
)

// Set is an unordered collection of unique strings.
type Set struct {
	m map[string]struct{}
}

// NewSet creates a new empty Set.
func NewSet() *Set {
	return &Set{
		m: make(map[string]struct{}),
	}
}

// Add adds one or more members to the set.
// Returns the number of elements that were added to the set (excluding existing).
func (s *Set) Add(members ...string) int {
	added := 0
	for _, member := range members {
		if _, exists := s.m[member]; !exists {
			s.m[member] = struct{}{}
			added++
		}
	}
	return added
}

// Remove removes one or more members from the set.
// Returns the number of elements that were successfully removed.
func (s *Set) Remove(members ...string) int {
	removed := 0
	for _, member := range members {
		if _, exists := s.m[member]; exists {
			delete(s.m, member)
			removed++
		}
	}
	return removed
}

// Contains returns true if the member exists in the set.
func (s *Set) Contains(member string) bool {
	_, exists := s.m[member]
	return exists
}

// Size returns the number of elements in the set.
func (s *Set) Size() int {
	return len(s.m)
}

// Members returns all elements as a slice.
func (s *Set) Members() []string {
	res := make([]string, 0, len(s.m))
	for member := range s.m {
		res = append(res, member)
	}
	return res
}

// Pop removes and returns a random element from the set.
func (s *Set) Pop() (string, bool) {
	if len(s.m) == 0 {
		return "", false
	}
	// map iteration in Go is pseudo-random
	for member := range s.m {
		delete(s.m, member)
		return member, true
	}
	return "", false
}

// Random returns count random elements without removing them.
// If count > 0, returns up to count unique elements.
// If count < 0, returns |count| elements, allowing duplicates.
func (s *Set) Random(count int) []string {
	if len(s.m) == 0 || count == 0 {
		return nil
	}

	if count > 0 {
		limit := count
		if limit > len(s.m) {
			limit = len(s.m)
		}
		res := make([]string, 0, limit)
		// Rely on Go's pseudo-random map iteration for unique random selection
		// (For true unbiased randomness we'd need to copy to array and shuffle,
		// but this approximation is acceptable for basic usage.)
		for member := range s.m {
			res = append(res, member)
			if len(res) == limit {
				break
			}
		}
		return res
	}

	// count < 0: duplicates allowed
	target := -count
	res := make([]string, 0, target)
	members := s.Members()
	for i := 0; i < target; i++ {
		idx := rand.Intn(len(members))
		res = append(res, members[idx])
	}
	return res
}

// Intersection returns a new Set containing elements present in all provided sets.
func Intersection(sets ...*Set) *Set {
	if len(sets) == 0 {
		return NewSet()
	}
	
	// Optimization: start with the smallest set
	smallest := sets[0]
	for _, s := range sets[1:] {
		if s.Size() < smallest.Size() {
			smallest = s
		}
	}
	
	res := NewSet()
	if smallest.Size() == 0 {
		return res
	}

	for member := range smallest.m {
		presentInAll := true
		for _, s := range sets {
			if s == smallest {
				continue
			}
			if !s.Contains(member) {
				presentInAll = false
				break
			}
		}
		if presentInAll {
			res.Add(member)
		}
	}
	return res
}

// Union returns a new Set containing elements present in any of the provided sets.
func Union(sets ...*Set) *Set {
	res := NewSet()
	for _, s := range sets {
		for member := range s.m {
			res.Add(member)
		}
	}
	return res
}

// Difference returns a new Set containing elements present in the first set but not in any others.
func Difference(sets ...*Set) *Set {
	if len(sets) == 0 {
		return NewSet()
	}
	
	res := NewSet()
	first := sets[0]
	
	for member := range first.m {
		presentInOther := false
		for _, s := range sets[1:] {
			if s.Contains(member) {
				presentInOther = true
				break
			}
		}
		if !presentInOther {
			res.Add(member)
		}
	}
	return res
}

// MemorySize calculates the total byte footprint of the Set.
func (s *Set) MemorySize() int {
	// Base size + (string length + map entry overhead) per element
	size := 24 
	for member := range s.m {
		size += 16 + len(member) // approx 16 bytes per string pointer/header + length
	}
	return size
}

// MarshalJSON serializes the Set as a JSON array of strings.
func (s *Set) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.Members())
}

// UnmarshalJSON deserializes a JSON array of strings back into a Set.
func (s *Set) UnmarshalJSON(data []byte) error {
	var items []string
	if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	if s.m == nil {
		s.m = make(map[string]struct{})
	}
	for _, item := range items {
		s.Add(item)
	}
	return nil
}

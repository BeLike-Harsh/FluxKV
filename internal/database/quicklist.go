package database

import (
	"encoding/json"
	"errors"
)

var (
	ErrQuickListIndexOutOfBounds = errors.New("quicklist index out of bounds")
)

const (
	defaultMaxZipListEntries = 512
	defaultMaxZipListBytes   = 8192
)

// QuickListNode is a node in the QuickList doubly-linked list.
type QuickListNode struct {
	zl    *ZipList
	prev  *QuickListNode
	next  *QuickListNode
	count int // Number of items in this node for O(1) LLEN
	sz    int // Byte size for memory accounting
}

// QuickList is a doubly-linked list of ZipLists.
type QuickList struct {
	head  *QuickListNode
	tail  *QuickListNode
	count int // Total elements
}

// NewQuickList creates a new QuickList.
func NewQuickList() *QuickList {
	return &QuickList{}
}

// Len returns the total number of items in the list.
func (ql *QuickList) Len() int {
	return ql.count
}

// PushFront inserts a value at the head of the list.
func (ql *QuickList) PushFront(val string) {
	if ql.head == nil {
		node := &QuickListNode{zl: NewZipList()}
		ql.head, ql.tail = node, node
	}
	
	node := ql.head
	// Check if node exceeds limit
	if node.count >= defaultMaxZipListEntries || node.sz >= defaultMaxZipListBytes {
		// Create a new node instead of splitting, since we're pushing front
		newNode := &QuickListNode{zl: NewZipList()}
		newNode.next = ql.head
		ql.head.prev = newNode
		ql.head = newNode
		node = newNode
	}
	
	node.zl.PushFront(val)
	node.count++
	node.sz = node.zl.ByteSize()
	ql.count++
}

// PushBack inserts a value at the tail of the list.
func (ql *QuickList) PushBack(val string) {
	if ql.tail == nil {
		node := &QuickListNode{zl: NewZipList()}
		ql.head, ql.tail = node, node
	}
	
	node := ql.tail
	if node.count >= defaultMaxZipListEntries || node.sz >= defaultMaxZipListBytes {
		newNode := &QuickListNode{zl: NewZipList()}
		newNode.prev = ql.tail
		ql.tail.next = newNode
		ql.tail = newNode
		node = newNode
	}
	
	node.zl.PushBack(val)
	node.count++
	node.sz = node.zl.ByteSize()
	ql.count++
}

// PopFront removes and returns the first element.
func (ql *QuickList) PopFront() (string, bool) {
	if ql.head == nil {
		return "", false
	}
	
	val, ok := ql.head.zl.PopFront()
	if !ok {
		return "", false
	}
	
	ql.head.count--
	ql.head.sz = ql.head.zl.ByteSize()
	ql.count--
	
	if ql.head.count == 0 {
		ql.head = ql.head.next
		if ql.head != nil {
			ql.head.prev = nil
		} else {
			ql.tail = nil
		}
	}
	
	return val, true
}

// PopBack removes and returns the last element.
func (ql *QuickList) PopBack() (string, bool) {
	if ql.tail == nil {
		return "", false
	}
	
	val, ok := ql.tail.zl.PopBack()
	if !ok {
		return "", false
	}
	
	ql.tail.count--
	ql.tail.sz = ql.tail.zl.ByteSize()
	ql.count--
	
	if ql.tail.count == 0 {
		ql.tail = ql.tail.prev
		if ql.tail != nil {
			ql.tail.next = nil
		} else {
			ql.head = nil
		}
	}
	
	return val, true
}

// Range returns a slice of elements in the specified range [start, stop].
func (ql *QuickList) Range(start, stop int) []string {
	if ql.count == 0 {
		return nil
	}
	
	if start < 0 {
		start = ql.count + start
	}
	if stop < 0 {
		stop = ql.count + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= ql.count {
		stop = ql.count - 1
	}
	if start > stop {
		return nil
	}
	
	res := make([]string, 0, stop-start+1)
	
	// Fast path to the correct node
	node := ql.head
	currIdx := 0
	for node != nil {
		if currIdx+node.count > start {
			break
		}
		currIdx += node.count
		node = node.next
	}
	
	if node == nil {
		return res
	}
	
	// Iterate through ZipLists
	offset := zlHeaderSize
	zlIdx := 0
	
	// Advance to start in current node
	for zlIdx < (start - currIdx) {
		_, pLen := decodePrevLen(node.zl.data, offset)
		_, dLen := decodeData(node.zl.data, offset+pLen)
		offset += pLen + dLen
		zlIdx++
	}
	
	collected := 0
	target := stop - start + 1
	
	for node != nil && collected < target {
		for zlIdx < node.count && collected < target {
			_, pLen := decodePrevLen(node.zl.data, offset)
			val, dLen := decodeData(node.zl.data, offset+pLen)
			res = append(res, val)
			collected++
			offset += pLen + dLen
			zlIdx++
		}
		node = node.next
		zlIdx = 0
		offset = zlHeaderSize
	}
	
	return res
}

// findNodeAndOffset locates the node and byte offset for a specific index.
func (ql *QuickList) findNodeAndOffset(index int) (*QuickListNode, int) {
	if ql.count == 0 {
		return nil, 0
	}
	
	if index < 0 {
		index = ql.count + index
	}
	if index < 0 || index >= ql.count {
		return nil, 0
	}
	
	node := ql.head
	currIdx := 0
	for node != nil {
		if currIdx+node.count > index {
			break
		}
		currIdx += node.count
		node = node.next
	}
	
	if node == nil {
		return nil, 0
	}
	
	offset := zlHeaderSize
	target := index - currIdx
	for i := 0; i < target; i++ {
		_, pLen := decodePrevLen(node.zl.data, offset)
		_, dLen := decodeData(node.zl.data, offset+pLen)
		offset += pLen + dLen
	}
	
	return node, offset
}

// Index returns the element at the specified index.
func (ql *QuickList) Index(index int) (string, bool) {
	node, offset := ql.findNodeAndOffset(index)
	if node == nil {
		return "", false
	}
	
	_, pLen := decodePrevLen(node.zl.data, offset)
	val, _ := decodeData(node.zl.data, offset+pLen)
	return val, true
}

// Set replaces the element at the specified index.
func (ql *QuickList) Set(index int, val string) bool {
	node, offset := ql.findNodeAndOffset(index)
	if node == nil {
		return false
	}
	
	node.zl.DeleteAtOffset(offset)
	node.zl.InsertAtOffset(offset, val)
	node.sz = node.zl.ByteSize()
	return true
}

// Remove deletes elements matching the value. 
// count > 0: remove elements moving from head to tail.
// count < 0: remove elements moving from tail to head.
// count == 0: remove all elements.
func (ql *QuickList) Remove(count int, val string) int {
	removed := 0
	if count == 0 {
		// Just iterate and delete all matches
		currIdx := 0
		for currIdx < ql.count {
			node, offset := ql.findNodeAndOffset(currIdx)
			_, pLen := decodePrevLen(node.zl.data, offset)
			currVal, _ := decodeData(node.zl.data, offset+pLen)
			if currVal == val {
				node.zl.DeleteAtOffset(offset)
				node.count--
				node.sz = node.zl.ByteSize()
				ql.count--
				removed++
				if node.count == 0 {
					ql.deleteNode(node)
				}
			} else {
				currIdx++
			}
		}
	} else if count > 0 {
		currIdx := 0
		for currIdx < ql.count && removed < count {
			node, offset := ql.findNodeAndOffset(currIdx)
			_, pLen := decodePrevLen(node.zl.data, offset)
			currVal, _ := decodeData(node.zl.data, offset+pLen)
			if currVal == val {
				node.zl.DeleteAtOffset(offset)
				node.count--
				node.sz = node.zl.ByteSize()
				ql.count--
				removed++
				if node.count == 0 {
					ql.deleteNode(node)
				}
			} else {
				currIdx++
			}
		}
	} else {
		// count < 0: reverse search
		target := -count
		currIdx := ql.count - 1
		for currIdx >= 0 && removed < target {
			node, offset := ql.findNodeAndOffset(currIdx)
			_, pLen := decodePrevLen(node.zl.data, offset)
			currVal, _ := decodeData(node.zl.data, offset+pLen)
			if currVal == val {
				node.zl.DeleteAtOffset(offset)
				node.count--
				node.sz = node.zl.ByteSize()
				ql.count--
				removed++
				if node.count == 0 {
					ql.deleteNode(node)
				}
			}
			currIdx--
		}
	}
	return removed
}

func (ql *QuickList) deleteNode(node *QuickListNode) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		ql.head = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	} else {
		ql.tail = node.prev
	}
}

// Pos returns the first index of the matching value.
func (ql *QuickList) Pos(val string) int {
	currIdx := 0
	node := ql.head
	for node != nil {
		offset := zlHeaderSize
		for i := 0; i < node.count; i++ {
			_, pLen := decodePrevLen(node.zl.data, offset)
			currVal, dLen := decodeData(node.zl.data, offset+pLen)
			if currVal == val {
				return currIdx
			}
			offset += pLen + dLen
			currIdx++
		}
		node = node.next
	}
	return -1
}

// Insert inserts a value before or after the pivot.
func (ql *QuickList) Insert(pivot string, val string, after bool) int {
	node := ql.head
	currIdx := 0
	for node != nil {
		offset := zlHeaderSize
		for i := 0; i < node.count; i++ {
			_, pLen := decodePrevLen(node.zl.data, offset)
			currVal, dLen := decodeData(node.zl.data, offset+pLen)
			
			if currVal == pivot {
				targetOffset := offset
				if after {
					targetOffset = offset + pLen + dLen
				}
				node.zl.InsertAtOffset(targetOffset, val)
				node.count++
				node.sz = node.zl.ByteSize()
				ql.count++
				
				// Optional: Node splitting logic here if node gets too big
				if node.count >= defaultMaxZipListEntries*2 || node.sz >= defaultMaxZipListBytes*2 {
					// Hard split logic omitted for simplicity, but in a real DB we'd split it here.
				}
				
				return ql.count
			}
			offset += pLen + dLen
			currIdx++
		}
		node = node.next
	}
	return -1 // pivot not found
}

// Trim removes all elements outside the given range.
func (ql *QuickList) Trim(start, stop int) {
	if ql.count == 0 {
		return
	}
	
	if start < 0 {
		start = ql.count + start
	}
	if stop < 0 {
		stop = ql.count + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= ql.count {
		stop = ql.count - 1
	}
	
	if start > stop {
		ql.head = nil
		ql.tail = nil
		ql.count = 0
		return
	}
	
	// Fast way: grab the range, clear the list, and rebuild.
	// Since ZipList byte manipulation for massive trims is complex and error-prone,
	// and strings are GC-friendly, this is a clean approach for now.
	res := ql.Range(start, stop)
	ql.head = nil
	ql.tail = nil
	ql.count = 0
	
	for _, val := range res {
		ql.PushBack(val)
	}
}

// MemorySize calculates the total byte footprint of the QuickList.
func (ql *QuickList) MemorySize() int {
	size := 40 // base quicklist struct overhead
	node := ql.head
	for node != nil {
		size += 48 // node overhead (pointers + ints)
		size += node.sz
		node = node.next
	}
	return size
}

// MarshalJSON serializes the QuickList as a simple JSON array of strings.
func (ql *QuickList) MarshalJSON() ([]byte, error) {
	return json.Marshal(ql.Range(0, -1))
}

// UnmarshalJSON deserializes a JSON array of strings back into a QuickList.
func (ql *QuickList) UnmarshalJSON(data []byte) error {
	var items []string
	if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	for _, item := range items {
		ql.PushBack(item)
	}
	return nil
}

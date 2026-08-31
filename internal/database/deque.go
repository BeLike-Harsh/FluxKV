package database

import (
	"encoding/json"
	"errors"
)

var ErrDequeEmpty = errors.New("deque is empty")

// Deque represents a dynamically-resizing Ring Buffer.
type Deque struct {
	buffer []string
	head   int
	tail   int
	count  int
}

// NewDeque creates a new Deque with an initial capacity.
func NewDeque() *Deque {
	return &Deque{
		buffer: make([]string, 16),
		head:   0,
		tail:   0,
		count:  0,
	}
}

func (d *Deque) resize() {
	newCap := len(d.buffer) * 2
	newBuf := make([]string, newCap)
	
	// Copy elements in order
	for i := 0; i < d.count; i++ {
		newBuf[i] = d.buffer[(d.head+i)%len(d.buffer)]
	}
	
	d.buffer = newBuf
	d.head = 0
	d.tail = d.count
}

// PushBack adds an element to the back (tail) of the deque.
func (d *Deque) PushBack(val string) {
	if d.count == len(d.buffer) {
		d.resize()
	}
	d.buffer[d.tail] = val
	d.tail = (d.tail + 1) % len(d.buffer)
	d.count++
}

// PushFront adds an element to the front (head) of the deque.
func (d *Deque) PushFront(val string) {
	if d.count == len(d.buffer) {
		d.resize()
	}
	d.head = (d.head - 1 + len(d.buffer)) % len(d.buffer)
	d.buffer[d.head] = val
	d.count++
}

// PopBack removes and returns the element at the back (tail).
func (d *Deque) PopBack() (string, error) {
	if d.count == 0 {
		return "", ErrDequeEmpty
	}
	d.tail = (d.tail - 1 + len(d.buffer)) % len(d.buffer)
	val := d.buffer[d.tail]
	d.buffer[d.tail] = "" // clear for GC
	d.count--
	return val, nil
}

// PopFront removes and returns the element at the front (head).
func (d *Deque) PopFront() (string, error) {
	if d.count == 0 {
		return "", ErrDequeEmpty
	}
	val := d.buffer[d.head]
	d.buffer[d.head] = "" // clear for GC
	d.head = (d.head + 1) % len(d.buffer)
	d.count--
	return val, nil
}

// Len returns the number of elements in the deque.
func (d *Deque) Len() int {
	return d.count
}

// MemorySize returns the approximate memory size of the Deque.
func (d *Deque) MemorySize() int {
	size := 24 // slice header
	for i := 0; i < d.count; i++ {
		idx := (d.head + i) % len(d.buffer)
		size += 16 + len(d.buffer[idx]) // string header + data
	}
	// Also account for the unused capacity to be accurate
	size += (len(d.buffer) - d.count) * 16 
	return size
}

// MarshalJSON customizes JSON serialization by outputting a standard slice.
func (d *Deque) MarshalJSON() ([]byte, error) {
	items := make([]string, d.count)
	for i := 0; i < d.count; i++ {
		items[i] = d.buffer[(d.head+i)%len(d.buffer)]
	}
	return json.Marshal(items)
}

// UnmarshalJSON customizes JSON deserialization from a standard slice.
func (d *Deque) UnmarshalJSON(data []byte) error {
	var items []string
	if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	
	cap := 16
	for cap < len(items) {
		cap *= 2
	}
	
	d.buffer = make([]string, cap)
	copy(d.buffer, items)
	d.head = 0
	d.tail = len(items)
	if d.tail == cap {
		d.tail = 0
	}
	d.count = len(items)
	
	return nil
}

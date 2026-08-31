package database

import (
	"encoding/binary"
	"errors"
)

/*
ZipList layout (little-endian for numeric fields):
<zlbytes> <zltail> <zllen> <entry> <entry> ... <zlend>
zlbytes : 4 bytes (uint32) - Total bytes of the ziplist.
zltail  : 4 bytes (uint32) - Byte offset of the last entry.
zllen   : 2 bytes (uint16) - Number of entries. If >= 65535, we need to traverse to count.
zlend   : 1 byte  (uint8)  - 0xFF (255) marking the end of the ziplist.

Entry layout:
<prevlen> <encoding> <data>
prevlen:
  - If length < 254 bytes: 1 byte
  - If length >= 254 bytes: 5 bytes (0xFE followed by 4-byte uint32)
encoding:
  - 00xxxxxx: 1 byte encoding for string length <= 63.
  - 01xxxxxx xxxxxxxx: 2 byte encoding for string length <= 16383.
  - 10000000 xxxxxxxx xxxxxxxx xxxxxxxx xxxxxxxx: 5 byte encoding for string length >= 16384 (32-bit len).
*/

const (
	zlHeaderSize = 10 // 4 (zlbytes) + 4 (zltail) + 2 (zllen)
	zlEnd        = 0xFF
)

var (
	ErrZipListIndexOutOfBounds = errors.New("ziplist index out of bounds")
)

// ZipList is a highly compact, byte-oriented list data structure.
type ZipList struct {
	data []byte
}

// NewZipList creates a new, empty ZipList.
func NewZipList() *ZipList {
	zl := &ZipList{
		data: make([]byte, zlHeaderSize+1),
	}
	binary.LittleEndian.PutUint32(zl.data[0:4], uint32(zlHeaderSize+1)) // zlbytes
	binary.LittleEndian.PutUint32(zl.data[4:8], uint32(zlHeaderSize))   // zltail (points to zlend for empty list)
	binary.LittleEndian.PutUint16(zl.data[8:10], 0)                     // zllen
	zl.data[zlHeaderSize] = zlEnd                                       // zlend
	return zl
}

// zlbytes returns total bytes of ziplist
func (zl *ZipList) zlbytes() uint32 {
	return binary.LittleEndian.Uint32(zl.data[0:4])
}

// zltail returns byte offset to last entry
func (zl *ZipList) zltail() uint32 {
	return binary.LittleEndian.Uint32(zl.data[4:8])
}

// zllen returns number of entries
func (zl *ZipList) zllen() uint16 {
	return binary.LittleEndian.Uint16(zl.data[8:10])
}

func (zl *ZipList) setZlbytes(v uint32) {
	binary.LittleEndian.PutUint32(zl.data[0:4], v)
}

func (zl *ZipList) setZltail(v uint32) {
	binary.LittleEndian.PutUint32(zl.data[4:8], v)
}

func (zl *ZipList) setZllen(v uint16) {
	binary.LittleEndian.PutUint16(zl.data[8:10], v)
}

// encodePrevLen returns the byte representation of previous entry length.
func encodePrevLen(l int) []byte {
	if l < 254 {
		return []byte{byte(l)}
	}
	buf := make([]byte, 5)
	buf[0] = 0xFE
	binary.LittleEndian.PutUint32(buf[1:], uint32(l))
	return buf
}

// decodePrevLen reads the previous entry length from the given offset.
// It returns (length, bytesRead)
func decodePrevLen(data []byte, offset int) (int, int) {
	if data[offset] < 254 {
		return int(data[offset]), 1
	}
	return int(binary.LittleEndian.Uint32(data[offset+1 : offset+5])), 5
}

// encodeData creates the encoding header + data payload for a string.
func encodeData(val string) []byte {
	l := len(val)
	var buf []byte
	if l <= 63 {
		buf = make([]byte, 1+l)
		buf[0] = byte(l)
		copy(buf[1:], val)
	} else if l <= 16383 {
		buf = make([]byte, 2+l)
		buf[0] = byte(0x40 | (l >> 8)) // 01xxxxxx
		buf[1] = byte(l & 0xFF)
		copy(buf[2:], val)
	} else {
		buf = make([]byte, 5+l)
		buf[0] = 0x80 // 10000000
		binary.LittleEndian.PutUint32(buf[1:5], uint32(l))
		copy(buf[5:], val)
	}
	return buf
}

// decodeData reads the string data at the offset (pointing to encoding header).
// Returns (value, bytesRead)
func decodeData(data []byte, offset int) (string, int) {
	b := data[offset]
	if (b & 0xC0) == 0x00 { // 00xxxxxx
		l := int(b & 0x3F)
		return string(data[offset+1 : offset+1+l]), 1 + l
	} else if (b & 0xC0) == 0x40 { // 01xxxxxx
		l := (int(b&0x3F) << 8) | int(data[offset+1])
		return string(data[offset+2 : offset+2+l]), 2 + l
	} else if b == 0x80 { // 10000000
		l := int(binary.LittleEndian.Uint32(data[offset+1 : offset+5]))
		return string(data[offset+5 : offset+5+l]), 5 + l
	}
	return "", 0 // Should not happen
}

// entrySize calculates the size of an entire entry at offset.
func entrySize(data []byte, offset int) int {
	_, prevLenSize := decodePrevLen(data, offset)
	_, dataSize := decodeData(data, offset+prevLenSize)
	return prevLenSize + dataSize
}

// PushFront inserts a value at the head of the ZipList.
func (zl *ZipList) PushFront(val string) {
	zl.InsertAtOffset(zlHeaderSize, val)
}

// PushBack inserts a value at the tail of the ZipList.
func (zl *ZipList) PushBack(val string) {
	zl.InsertAtOffset(int(zl.zltail()), val)
}

// InsertAtOffset inserts a new value starting at the exact byte offset.
func (zl *ZipList) InsertAtOffset(offset int, val string) {
	// If inserting at zlend, prevLen is size of tail entry.
	// Otherwise, prevLen is prevLen of the entry currently at 'offset'.
	var prevLen int
	
	if offset == int(zl.zlbytes()-1) {
		// Pushing back (inserting at zlend)
		tailOffset := int(zl.zltail())
		if tailOffset != zlHeaderSize {
			prevLen = entrySize(zl.data, tailOffset)
		}
	} else {
		// Inserting before an existing entry
		if offset == zlHeaderSize {
			prevLen = 0
		} else {
			// Actually we need to decode the prevLen of the entry at offset
			prevLen, _ = decodePrevLen(zl.data, offset)
		}
	}

	prevLenBytes := encodePrevLen(prevLen)
	dataBytes := encodeData(val)
	newEntrySize := len(prevLenBytes) + len(dataBytes)

	// We might need to resize the next entry's prevLen header (cascading update)
	// For simplicity in this implementation, we will just shift and update the next entry's prevLen once,
	// and assume it doesn't trigger a multi-stage cascade. (In a full Redis ziplist, cascade update is needed).
	
	var nextEntryPrevLenBytes []byte
	var oldNextEntryPrevLenSize int
	var newNextEntryPrevLenSize int

	if offset != int(zl.zlbytes()-1) {
		// There is a next entry. We must update its prevlen field.
		_, oldNextEntryPrevLenSize = decodePrevLen(zl.data, offset)
		nextEntryPrevLenBytes = encodePrevLen(newEntrySize)
		newNextEntryPrevLenSize = len(nextEntryPrevLenBytes)
	}

	diff := newEntrySize + (newNextEntryPrevLenSize - oldNextEntryPrevLenSize)
	
	// Allocate new slice
	newZl := make([]byte, len(zl.data)+diff)
	
	// Copy up to offset
	copy(newZl[:offset], zl.data[:offset])
	
	// Write new entry
	curr := offset
	copy(newZl[curr:], prevLenBytes)
	curr += len(prevLenBytes)
	copy(newZl[curr:], dataBytes)
	curr += len(dataBytes)
	
	// Write next entry's new prevlen if exists
	if offset != int(zl.zlbytes()-1) {
		copy(newZl[curr:], nextEntryPrevLenBytes)
		curr += len(nextEntryPrevLenBytes)
		// Copy remainder of the next entry and the rest of the list
		remainderOffset := offset + oldNextEntryPrevLenSize
		copy(newZl[curr:], zl.data[remainderOffset:])
	}

	zl.data = newZl
	zl.setZlbytes(uint32(len(zl.data)))
	zl.setZllen(zl.zllen() + 1)

	// Update tail offset
	if offset == int(zl.zlbytes()-1)-diff {
		// We pushed to the very back
		zl.setZltail(uint32(offset))
	} else {
		// Inserted in middle or front. Tail shifted by diff.
		zl.setZltail(zl.zltail() + uint32(diff))
	}
}

// Iterate visits all entries forward.
func (zl *ZipList) Iterate(cb func(val string) bool) {
	offset := zlHeaderSize
	for zl.data[offset] != zlEnd {
		_, pLen := decodePrevLen(zl.data, offset)
		val, dLen := decodeData(zl.data, offset+pLen)
		if !cb(val) {
			break
		}
		offset += pLen + dLen
	}
}

// ReverseIterate visits all entries backward.
func (zl *ZipList) ReverseIterate(cb func(val string) bool) {
	offset := int(zl.zltail())
	for offset >= zlHeaderSize && zl.data[offset] != zlEnd {
		pLenVal, pLen := decodePrevLen(zl.data, offset)
		val, _ := decodeData(zl.data, offset+pLen)
		if !cb(val) {
			break
		}
		if pLenVal == 0 {
			break // Reached the head
		}
		offset -= pLenVal
	}
}

// Length returns the number of entries in O(1).
func (zl *ZipList) Length() int {
	return int(zl.zllen())
}

// PopFront removes and returns the first element.
func (zl *ZipList) PopFront() (string, bool) {
	if zl.zllen() == 0 {
		return "", false
	}
	return zl.DeleteAtOffset(zlHeaderSize), true
}

// PopBack removes and returns the last element.
func (zl *ZipList) PopBack() (string, bool) {
	if zl.zllen() == 0 {
		return "", false
	}
	return zl.DeleteAtOffset(int(zl.zltail())), true
}

// DeleteAtOffset removes the entry at the exact byte offset and returns its value.
func (zl *ZipList) DeleteAtOffset(offset int) string {
	_, pLen := decodePrevLen(zl.data, offset)
	val, dLen := decodeData(zl.data, offset+pLen)
	entrySize := pLen + dLen

	var nextEntryPrevLenBytes []byte
	var oldNextEntryPrevLenSize int
	var newNextEntryPrevLenSize int
	hasNext := false

	if offset+entrySize < int(zl.zlbytes()-1) {
		hasNext = true
		_, oldNextEntryPrevLenSize = decodePrevLen(zl.data, offset+entrySize)
		// Next entry's prevLen becomes this entry's prevLen
		prevLenVal, _ := decodePrevLen(zl.data, offset)
		nextEntryPrevLenBytes = encodePrevLen(prevLenVal)
		newNextEntryPrevLenSize = len(nextEntryPrevLenBytes)
	}

	diff := -entrySize + (newNextEntryPrevLenSize - oldNextEntryPrevLenSize)
	newZl := make([]byte, len(zl.data)+diff)
	
	// Copy up to offset
	copy(newZl[:offset], zl.data[:offset])

	if hasNext {
		// Update next entry's prevlen
		curr := offset
		copy(newZl[curr:], nextEntryPrevLenBytes)
		curr += len(nextEntryPrevLenBytes)
		
		remainderOffset := offset + entrySize + oldNextEntryPrevLenSize
		copy(newZl[curr:], zl.data[remainderOffset:])
	} else {
		// We deleted the tail entry, so just copy the end byte
		copy(newZl[offset:], zl.data[offset+entrySize:])
	}

	zl.data = newZl
	zl.setZlbytes(uint32(len(zl.data)))
	zl.setZllen(zl.zllen() - 1)

	if zl.zllen() == 0 {
		zl.setZltail(zlHeaderSize)
	} else {
		if hasNext {
			// Find the new tail by walking backward from end? Or just calculate if we know we didn't delete the tail.
			// Actually, if we deleted something before the tail, tail offset shifted by diff.
			zl.setZltail(zl.zltail() + uint32(diff))
		} else {
			// We deleted the tail. The new tail is the entry before the deleted one.
			prevLenVal, _ := decodePrevLen(zl.data, offset)
			zl.setZltail(uint32(offset - prevLenVal))
		}
	}

	return val
}

// ByteSize returns the raw memory footprint.
func (zl *ZipList) ByteSize() int {
	return len(zl.data)
}

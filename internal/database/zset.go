package database

import (
	"encoding/json"
	"math/rand"
)

const (
	ZSkipListMaxLevel = 32
	ZSkipListP        = 0.25
)

type zskiplistLevel struct {
	forward *zskiplistNode
	span    int
}

type zskiplistNode struct {
	member   string
	score    float64
	backward *zskiplistNode
	level    []zskiplistLevel
}

type zskiplist struct {
	header *zskiplistNode
	tail   *zskiplistNode
	length int
	level  int
}

func newZSkipList() *zskiplist {
	zsl := &zskiplist{
		level:  1,
		length: 0,
		header: &zskiplistNode{
			level: make([]zskiplistLevel, ZSkipListMaxLevel),
		},
	}
	return zsl
}

func randomLevel() int {
	level := 1
	for (float64(rand.Int()&0xFFFF)/float64(0xFFFF)) < ZSkipListP {
		level++
	}
	if level < ZSkipListMaxLevel {
		return level
	}
	return ZSkipListMaxLevel
}

func (zsl *zskiplist) insert(score float64, member string) *zskiplistNode {
	var update [ZSkipListMaxLevel]*zskiplistNode
	var rank [ZSkipListMaxLevel]int

	x := zsl.header
	for i := zsl.level - 1; i >= 0; i-- {
		if i == zsl.level-1 {
			rank[i] = 0
		} else {
			rank[i] = rank[i+1]
		}
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member < member)) {
			rank[i] += x.level[i].span
			x = x.level[i].forward
		}
		update[i] = x
	}

	level := randomLevel()
	if level > zsl.level {
		for i := zsl.level; i < level; i++ {
			rank[i] = 0
			update[i] = zsl.header
			update[i].level[i].span = zsl.length
		}
		zsl.level = level
	}

	x = &zskiplistNode{
		score:  score,
		member: member,
		level:  make([]zskiplistLevel, level),
	}

	for i := 0; i < level; i++ {
		x.level[i].forward = update[i].level[i].forward
		update[i].level[i].forward = x

		x.level[i].span = update[i].level[i].span - (rank[0] - rank[i])
		update[i].level[i].span = (rank[0] - rank[i]) + 1
	}

	for i := level; i < zsl.level; i++ {
		update[i].level[i].span++
	}

	if update[0] == zsl.header {
		x.backward = nil
	} else {
		x.backward = update[0]
	}
	if x.level[0].forward != nil {
		x.level[0].forward.backward = x
	} else {
		zsl.tail = x
	}
	zsl.length++
	return x
}

func (zsl *zskiplist) deleteNode(x *zskiplistNode, update [ZSkipListMaxLevel]*zskiplistNode) {
	for i := 0; i < zsl.level; i++ {
		if update[i].level[i].forward == x {
			update[i].level[i].span += x.level[i].span - 1
			update[i].level[i].forward = x.level[i].forward
		} else {
			update[i].level[i].span -= 1
		}
	}
	if x.level[0].forward != nil {
		x.level[0].forward.backward = x.backward
	} else {
		zsl.tail = x.backward
	}
	for zsl.level > 1 && zsl.header.level[zsl.level-1].forward == nil {
		zsl.level--
	}
	zsl.length--
}

func (zsl *zskiplist) delete(score float64, member string) bool {
	var update [ZSkipListMaxLevel]*zskiplistNode
	x := zsl.header
	for i := zsl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member < member)) {
			x = x.level[i].forward
		}
		update[i] = x
	}
	x = x.level[0].forward
	if x != nil && score == x.score && x.member == member {
		zsl.deleteNode(x, update)
		return true
	}
	return false
}

func (zsl *zskiplist) getRank(score float64, member string) int {
	rank := 0
	x := zsl.header
	for i := zsl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member <= member)) {
			rank += x.level[i].span
			x = x.level[i].forward
		}
		if x != nil && x.member == member {
			return rank
		}
	}
	return 0
}

func (zsl *zskiplist) getNodeByRank(rank int) *zskiplistNode {
	if rank == 0 || rank > zsl.length {
		return nil
	}
	traversed := 0
	x := zsl.header
	for i := zsl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && traversed+x.level[i].span <= rank {
			traversed += x.level[i].span
			x = x.level[i].forward
		}
		if traversed == rank {
			return x
		}
	}
	return nil
}

// ZSet is a Sorted Set data structure.
type ZSet struct {
	dict map[string]float64
	zsl  *zskiplist
}

// NewZSet creates a new empty ZSet.
func NewZSet() *ZSet {
	return &ZSet{
		dict: make(map[string]float64),
		zsl:  newZSkipList(),
	}
}

// Add adds or updates the score of a member.
// Returns true if it was added (new), false if updated.
func (zs *ZSet) Add(score float64, member string) bool {
	if oldScore, exists := zs.dict[member]; exists {
		if oldScore == score {
			return false // No change
		}
		zs.zsl.delete(oldScore, member)
		zs.zsl.insert(score, member)
		zs.dict[member] = score
		return false
	}
	zs.zsl.insert(score, member)
	zs.dict[member] = score
	return true
}

// Remove removes a member. Returns true if it existed.
func (zs *ZSet) Remove(member string) bool {
	score, exists := zs.dict[member]
	if !exists {
		return false
	}
	zs.zsl.delete(score, member)
	delete(zs.dict, member)
	return true
}

// Score returns the score of a member and a bool indicating if it exists.
func (zs *ZSet) Score(member string) (float64, bool) {
	score, exists := zs.dict[member]
	return score, exists
}

// Rank returns the 0-based rank of the member.
func (zs *ZSet) Rank(member string) (int, bool) {
	score, exists := zs.dict[member]
	if !exists {
		return 0, false
	}
	rank := zs.zsl.getRank(score, member)
	return rank - 1, true
}

// RevRank returns the 0-based reverse rank of the member.
func (zs *ZSet) RevRank(member string) (int, bool) {
	score, exists := zs.dict[member]
	if !exists {
		return 0, false
	}
	rank := zs.zsl.getRank(score, member)
	return zs.zsl.length - rank, true
}

// Card returns the number of elements in the sorted set.
func (zs *ZSet) Card() int {
	return len(zs.dict)
}

type ZSetMember struct {
	Member string  `json:"member"`
	Score  float64 `json:"score"`
}

func (zs *ZSet) getRange(start, stop int, reverse bool) []ZSetMember {
	llen := zs.zsl.length
	if start < 0 {
		start = llen + start
	}
	if stop < 0 {
		stop = llen + stop
	}
	if start < 0 {
		start = 0
	}
	if start > stop || start >= llen {
		return nil
	}
	if stop >= llen {
		stop = llen - 1
	}
	rangeLen := stop - start + 1
	var node *zskiplistNode
	
	if reverse {
		node = zs.zsl.getNodeByRank(llen - start)
	} else {
		node = zs.zsl.getNodeByRank(start + 1)
	}

	res := make([]ZSetMember, 0, rangeLen)
	for i := 0; i < rangeLen; i++ {
		res = append(res, ZSetMember{
			Member: node.member,
			Score:  node.score,
		})
		if reverse {
			node = node.backward
		} else {
			node = node.level[0].forward
		}
	}
	return res
}

// Range returns elements between start and stop (inclusive, 0-based, supports negatives).
func (zs *ZSet) Range(start, stop int) []ZSetMember {
	return zs.getRange(start, stop, false)
}

// RevRange returns elements between start and stop in reverse order.
func (zs *ZSet) RevRange(start, stop int) []ZSetMember {
	return zs.getRange(start, stop, true)
}

// Count returns the number of elements with scores in the given range [min, max].
func (zs *ZSet) Count(min, max float64) int {
	// A more optimized version would traverse the skip list, but for simplicity we can just do a range scan.
	// We find the first element >= min, and count until > max.
	var count int
	node := zs.zsl.header.level[0].forward
	for node != nil {
		if node.score >= min && node.score <= max {
			count++
		} else if node.score > max {
			break
		}
		node = node.level[0].forward
	}
	return count
}

func (zs *ZSet) MemorySize() int {
	size := 32 // base overhead
	for member := range zs.dict {
		// dict entry (string + float64) + zsl node overhead (~48 bytes base + levels)
		// Approx: 16 (string header) + len(member) + 8 (score) + 48 (node)
		size += 72 + len(member)
	}
	return size
}

// MarshalJSON serializes the ZSet.
func (zs *ZSet) MarshalJSON() ([]byte, error) {
	// Serialize as an array of ZSetMember
	members := make([]ZSetMember, 0, len(zs.dict))
	node := zs.zsl.header.level[0].forward
	for node != nil {
		members = append(members, ZSetMember{Member: node.member, Score: node.score})
		node = node.level[0].forward
	}
	return json.Marshal(members)
}

// UnmarshalJSON deserializes a JSON array of ZSetMembers into a ZSet.
func (zs *ZSet) UnmarshalJSON(data []byte) error {
	var items []ZSetMember
	if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	zs.dict = make(map[string]float64)
	zs.zsl = newZSkipList()
	for _, item := range items {
		zs.Add(item.Score, item.Member)
	}
	return nil
}

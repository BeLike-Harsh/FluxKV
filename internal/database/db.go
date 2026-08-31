package database

import (
	"encoding/json"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/harsh/fluxkv/internal/eviction"
	"github.com/harsh/fluxkv/internal/logger"
	"github.com/harsh/fluxkv/internal/stats"
)

var (
	ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrNotFound  = errors.New("key not found")
)

type DataType string

const (
	TypeString DataType = "string"
	TypeList   DataType = "list"
	TypeHash   DataType = "hash"
	TypeSet    DataType = "set"
	TypeZSet   DataType = "zset"
	TypeDeque  DataType = "deque"
	TypePQ     DataType = "pq"
)

// Value represents a stored value in the database.
type Value struct {
	Type       DataType
	Data       any   // Underlying data depending on Type
	ExpiresAt  int64 // Unix timestamp in milliseconds. 0 means no expiration.
	Size       int64 // Approximate memory footprint of this value
	AccessMeta *atomic.Uint64 // Packs LastAccess (unix seconds) and Frequency
	Version    int64 // Modification version for WATCH
}

type jsonValue struct {
	Type      DataType        `json:"type"`
	Data      json.RawMessage `json:"data"`
	ExpiresAt int64           `json:"expires_at"`
	Size      int64           `json:"size"`
	Version   int64           `json:"version"`
}

// MarshalJSON customizes the JSON serialization for Value.
func (v *Value) MarshalJSON() ([]byte, error) {
	dataBytes, err := json.Marshal(v.Data)
	if err != nil {
		return nil, err
	}
	
	jv := jsonValue{
		Type:      v.Type,
		Data:      dataBytes,
		ExpiresAt: v.ExpiresAt,
		Size:      v.Size,
		Version:   v.Version,
	}
	return json.Marshal(jv)
}

// UnmarshalJSON customizes the JSON deserialization for Value.
func (v *Value) UnmarshalJSON(data []byte) error {
	var jv jsonValue
	if err := json.Unmarshal(data, &jv); err != nil {
		return err
	}

	v.Type = jv.Type
	v.ExpiresAt = jv.ExpiresAt
	v.Size = jv.Size
	v.Version = jv.Version
	
	// Recreate atomic metadata correctly on load
	v.AccessMeta = &atomic.Uint64{}
	v.AccessMeta.Store(packMeta(time.Now().Unix(), 1))

	switch v.Type {
	case TypeString:
		var str string
		if err := json.Unmarshal(jv.Data, &str); err != nil {
			return err
		}
		v.Data = str
	case TypeList:
		ql := NewQuickList()
		if err := json.Unmarshal(jv.Data, ql); err != nil {
			return err
		}
		v.Data = ql
	case TypeSet:
		set := NewSet()
		if err := json.Unmarshal(jv.Data, set); err != nil {
			return err
		}
		v.Data = set
	case TypeZSet:
		zset := NewZSet()
		if err := json.Unmarshal(jv.Data, zset); err != nil {
			return err
		}
		v.Data = zset
	case TypeDeque:
		deque := NewDeque()
		if err := json.Unmarshal(jv.Data, deque); err != nil {
			return err
		}
		v.Data = deque
	case TypePQ:
		pq := NewPriorityQueue()
		if err := json.Unmarshal(jv.Data, pq); err != nil {
			return err
		}
		v.Data = pq
	// Add cases for other complex types when implemented
	default:
		// Fallback for unknown types
		var obj any
		if err := json.Unmarshal(jv.Data, &obj); err != nil {
			return err
		}
		v.Data = obj
	}

	return nil
}

// Database represents the thread-safe in-memory key-value store.
type Database struct {
	mu            sync.RWMutex
	data          map[string]Value
	EvictMgr      *eviction.Manager
	globalVersion atomic.Int64
	logger        *logger.Logger
	stats         *stats.Manager
}

func (db *Database) nextVersion() int64 {
	return db.globalVersion.Add(1)
}

// New creates and returns a new Database instance.
func New(maxMemory int64, policy eviction.Policy, maxSamples int, l *logger.Logger, statMgr *stats.Manager) *Database {
	db := &Database{
		data:     make(map[string]Value),
		EvictMgr: eviction.NewManager(maxMemory, policy, maxSamples, l, statMgr),
		logger:   l,
		stats:    statMgr,
	}
	
	// Start active expiration goroutine running every 100ms
	go db.activeExpirationLoop(100 * time.Millisecond)
	
	return db
}

// activeExpirationLoop runs periodically to remove expired keys.
func (db *Database) activeExpirationLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	
	for range ticker.C {
		db.expireSomeKeys()
	}
}

// expireSomeKeys randomly samples keys and deletes expired ones.
func (db *Database) expireSomeKeys() {
	db.mu.Lock()
	defer db.mu.Unlock()

	now := time.Now().UnixMilli()
	keysChecked := 0

	for k, v := range db.data {
		if keysChecked >= 20 {
			break // Sample up to 20 keys per tick (Redis-like probabilistic approach)
		}
		keysChecked++
		if v.ExpiresAt > 0 && now >= v.ExpiresAt {
			if db.logger != nil {
				db.logger.Debugf("Active expiration: key %s expired", k)
			}
			if db.stats != nil {
				db.stats.ExpiredKeys.Add(1)
				db.stats.TotalKeys.Add(-1)
				db.decrementTypeKeyCount(v.Type)
			}
			db.EvictMgr.SubMemory(v.Size)
			delete(db.data, k)
		}
	}
}

// deleteIfExpired is a helper to passively expire a key upon access.
func (db *Database) deleteIfExpired(key string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()

	val, exists := db.data[key]
	if !exists {
		return false
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		if db.logger != nil {
			db.logger.Debugf("Passive expiration: key %s expired on access", key)
		}
		if db.stats != nil {
			db.stats.ExpiredKeys.Add(1)
			db.stats.TotalKeys.Add(-1)
			db.decrementTypeKeyCount(val.Type)
		}
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
		return true
	}
	return false
}

// DumpMap returns a shallow copy of the current database state.
func (db *Database) DumpMap() map[string]Value {
	db.mu.RLock()
	defer db.mu.RUnlock()

	copyMap := make(map[string]Value, len(db.data))
	for k, v := range db.data {
		copyMap[k] = v
	}
	return copyMap
}

// RestoreMap replaces the database state with the provided map.
func (db *Database) RestoreMap(data map[string]Value) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.data = data
}

// calculateSize returns the approximate memory cost of a key-value pair.
func calculateSize(key, value string) int64 {
	// key size + value size + rough overhead for map entry and Value struct
	return int64(len(key) + len(value) + 40)
}

func packMeta(lastAccess int64, freq uint32) uint64 {
	return (uint64(lastAccess) << 32) | uint64(freq)
}

func unpackMeta(val uint64) (int64, uint32) {
	return int64(val >> 32), uint32(val & 0xFFFFFFFF)
}

func updateAccess(meta *atomic.Uint64) {
	now := time.Now().Unix()
	for {
		oldVal := meta.Load()
		lastTime, freq := unpackMeta(oldVal)
		
		if lastTime == 0 {
			if meta.CompareAndSwap(oldVal, packMeta(now, 1)) {
				break
			}
			continue
		}

		// Decay frequency linearly: -1 per elapsed minute
		elapsed := now - lastTime
		if elapsed > 0 {
			decay := elapsed / 60
			if decay > 0 {
				if uint32(decay) > freq {
					freq = 0
				} else {
					freq -= uint32(decay)
				}
			}
		}
		
		if freq < math.MaxUint32 {
			freq++
		}
		
		if meta.CompareAndSwap(oldVal, packMeta(now, freq)) {
			break
		}
	}
}

// EvictDelete removes a key and acquires the write lock.
func (db *Database) EvictDelete(key string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	if val, exists := db.data[key]; exists {
		if db.stats != nil {
			db.stats.TotalKeys.Add(-1)
			db.decrementTypeKeyCount(val.Type)
		}
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
		return true
	}
	return false
}

// Set stores a string key-value pair in the database.
func (db *Database) Set(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setInternal(key, value)
}

func (db *Database) setInternal(key, value string) error {
	newSize := calculateSize(key, value)

	// Note: We're omitting eviction check in setInternal to avoid cyclic dependencies.
	// Typically, eviction is checked at the command execution layer before calling Set.

	if oldVal, exists := db.data[key]; exists {
		// Update existing key
		db.EvictMgr.SubMemory(oldVal.Size)
		db.EvictMgr.AddMemory(newSize)
		if db.stats != nil && oldVal.Type != TypeString {
			db.decrementTypeKeyCount(oldVal.Type)
			db.incrementTypeKeyCount(TypeString)
		}
	} else {
		// New key
		db.EvictMgr.AddMemory(newSize)
		if db.stats != nil {
			db.stats.TotalKeys.Add(1)
			db.incrementTypeKeyCount(TypeString)
		}
	}

	meta := &atomic.Uint64{}
	meta.Store(packMeta(time.Now().Unix(), 1))

	db.data[key] = Value{
		Type:       TypeString,
		Data:       value,
		ExpiresAt:  0, // A new SET clears any existing expiration
		Size:       newSize,
		AccessMeta: meta,
		Version:    db.nextVersion(), // Unique monotonic version to prevent ABA
	}
	
	return nil
}

// Get retrieves a string value by its key.
func (db *Database) Get(key string) (string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.getInternal(key)
}

func (db *Database) getInternal(key string) (string, error) {
	val, exists := db.data[key]
	if exists {
		updateAccess(val.AccessMeta)
	}

	if !exists {
		return "", ErrNotFound
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		return "", ErrNotFound // Passive expiration hides it, active loop will clean it up
	}

	if val.Type != TypeString {
		return "", ErrWrongType
	}

	strVal, ok := val.Data.(string)
	if !ok {
		return "", ErrWrongType
	}

	return strVal, nil
}

// Del removes a key from the database.
func (db *Database) Del(key string) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.delInternal(key)
}

func (db *Database) delInternal(key string) bool {
	if val, exists := db.data[key]; exists {
		if db.stats != nil {
			db.stats.TotalKeys.Add(-1)
			db.decrementTypeKeyCount(val.Type)
		}
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
		return true
	}
	return false
}

// Exists checks if a key exists in the database.
func (db *Database) Exists(key string) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.existsInternal(key)
}

func (db *Database) existsInternal(key string) bool {
	val, exists := db.data[key]
	if exists {
		updateAccess(val.AccessMeta)
	}

	if !exists {
		return false
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		return false
	}

	return true
}

// Keys returns all keys matching the '*' pattern.
func (db *Database) Keys() []string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.keysInternal()
}

func (db *Database) keysInternal() []string {
	keys := make([]string, 0, len(db.data))
	now := time.Now().UnixMilli()
	for k, v := range db.data {
		if v.ExpiresAt == 0 || now < v.ExpiresAt {
			keys = append(keys, k)
		}
	}
	return keys
}

// Expire sets a timeout on key.
func (db *Database) Expire(key string, seconds int) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.expireInternal(key, seconds)
}

func (db *Database) expireInternal(key string, seconds int) bool {
	val, exists := db.data[key]
	if !exists {
		return false
	}

	val.ExpiresAt = time.Now().UnixMilli() + int64(seconds*1000)
	val.Version = db.nextVersion() // Expiration change modifies version
	db.data[key] = val
	return true
}

// TTL returns the remaining time to live of a key that has a timeout.
func (db *Database) TTL(key string) int64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.ttlInternal(key)
}

func (db *Database) ttlInternal(key string) int64 {
	val, exists := db.data[key]
	if !exists {
		return -2
	}

	if val.ExpiresAt == 0 {
		return -1
	}

	remaining := val.ExpiresAt - time.Now().UnixMilli()
	if remaining < 0 {
		return -2
	}

	return remaining / 1000
}

// SampleKeys returns up to n pseudo-random keys and their metadata from the database.
func (db *Database) SampleKeys(n int, volatileOnly bool) []eviction.Sample {
	db.mu.RLock()
	defer db.mu.RUnlock()
	samples := make([]eviction.Sample, 0, n)
	now := time.Now().Unix()

	for k, v := range db.data {
		if volatileOnly && v.ExpiresAt == 0 {
			continue // Skip keys with no expiration
		}
		
		lastTime, freq := unpackMeta(v.AccessMeta.Load())
		
		// Apply decay for accurate sampling
		elapsed := now - lastTime
		if elapsed > 0 {
			decay := elapsed / 60
			if decay > 0 {
				if uint32(decay) > freq {
					freq = 0
				} else {
					freq -= uint32(decay)
				}
			}
		}

		samples = append(samples, eviction.Sample{
			Key:        k,
			LastAccess: lastTime,
			Frequency:  freq,
			ExpiresAt:  v.ExpiresAt,
		})
		
		if len(samples) >= n {
			break
		}
	}
	return samples
}

// -----------------------------------------------------------------------------
// Transaction Execution Wrapper
// -----------------------------------------------------------------------------

// DBEngine is the interface used by command execution, abstracting regular and transactional execution.
type DBEngine interface {
	Set(key, value string) error
	Get(key string) (string, error)
	Del(key string) bool
	Exists(key string) bool
	Keys() []string
	Expire(key string, seconds int) bool
	TTL(key string) int64
	GetEvictMgr() *eviction.Manager
	GetVersion(key string) int64

	// List Operations
	ListPush(key string, values []string, front bool) (int, error)
	ListPop(key string, front bool) (string, error)
	ListLen(key string) (int, error)
	ListRange(key string, start, stop int) ([]string, error)
	ListIndex(key string, index int) (string, error)
	ListSet(key string, index int, value string) error
	ListInsert(key string, pivot, value string, after bool) (int, error)
	ListRem(key string, count int, value string) (int, error)
	ListTrim(key string, start, stop int) error
	ListPos(key string, value string) (int, error)
	// Set Operations
	SetAdd(key string, members []string) (int, error)
	SetRem(key string, members []string) (int, error)
	SetMembers(key string) ([]string, error)
	SetIsMember(key string, member string) (int, error)
	SetCard(key string) (int, error)
	SetPop(key string, count int) ([]string, error)
	SetRandMember(key string, count int) ([]string, error)
	SetMove(source, destination, member string) (int, error)
	SetInter(keys []string) ([]string, error)
	SetUnion(keys []string) ([]string, error)
	SetDiff(keys []string) ([]string, error)
	SetInterStore(destination string, keys []string) (int, error)
	SetUnionStore(destination string, keys []string) (int, error)
	SetDiffStore(destination string, keys []string) (int, error)
	// ZSet Operations
	ZSetAdd(key string, score float64, member string) (int, error)
	ZSetRem(key string, member string) (int, error)
	ZSetScore(key string, member string) (float64, error)
	ZSetRank(key string, member string, reverse bool) (int, error)
	ZSetRange(key string, start, stop int, reverse bool) ([]ZSetMember, error)
	ZSetCard(key string) (int, error)
	ZSetCount(key string, min, max float64) (int, error)
	// Deque Operations
	DequePushFront(key string, values []string) (int, error)
	DequePushBack(key string, values []string) (int, error)
	DequePopFront(key string) (string, error)
	DequePopBack(key string) (string, error)
	DequeLen(key string) (int, error)
	// Priority Queue Operations
	PQPush(key string, priority float64, member string) (int, error)
	PQPop(key string) (PQNode, error)
	PQLen(key string) (int, error)
}

// GetEvictMgr returns the eviction manager.
func (db *Database) GetEvictMgr() *eviction.Manager {
	return db.EvictMgr
}

// txDB wraps Database and delegates to internal methods to avoid re-acquiring the lock.
type txDB struct {
	db *Database
}

func (t *txDB) Set(key, value string) error          { return t.db.setInternal(key, value) }
func (t *txDB) Get(key string) (string, error)       { return t.db.getInternal(key) }
func (t *txDB) Del(key string) bool                  { return t.db.delInternal(key) }
func (t *txDB) Exists(key string) bool               { return t.db.existsInternal(key) }
func (t *txDB) Keys() []string                       { return t.db.keysInternal() }
func (t *txDB) Expire(key string, seconds int) bool  { return t.db.expireInternal(key, seconds) }
func (t *txDB) TTL(key string) int64                 { return t.db.ttlInternal(key) }
func (t *txDB) GetEvictMgr() *eviction.Manager       { return t.db.EvictMgr }
func (t *txDB) GetVersion(key string) int64          { return t.db.getVersionInternal(key) }

func (t *txDB) ListPush(key string, values []string, front bool) (int, error) { return t.db.listPushInternal(key, values, front) }
func (t *txDB) ListPop(key string, front bool) (string, error) { return t.db.listPopInternal(key, front) }
func (t *txDB) ListLen(key string) (int, error) { return t.db.listLenInternal(key) }
func (t *txDB) ListRange(key string, start, stop int) ([]string, error) { return t.db.listRangeInternal(key, start, stop) }
func (t *txDB) ListIndex(key string, index int) (string, error) { return t.db.listIndexInternal(key, index) }
func (t *txDB) ListSet(key string, index int, value string) error { return t.db.listSetInternal(key, index, value) }
func (t *txDB) ListInsert(key string, pivot, value string, after bool) (int, error) { return t.db.listInsertInternal(key, pivot, value, after) }
func (t *txDB) ListRem(key string, count int, value string) (int, error) { return t.db.listRemInternal(key, count, value) }
func (t *txDB) ListTrim(key string, start, stop int) error { return t.db.listTrimInternal(key, start, stop) }
func (t *txDB) ListPos(key string, value string) (int, error) { return t.db.listPosInternal(key, value) }

func (t *txDB) SetAdd(key string, members []string) (int, error) { return t.db.setAddInternal(key, members) }
func (t *txDB) SetRem(key string, members []string) (int, error) { return t.db.setRemInternal(key, members) }
func (t *txDB) SetMembers(key string) ([]string, error) { return t.db.setMembersInternal(key) }
func (t *txDB) SetIsMember(key string, member string) (int, error) { return t.db.setIsMemberInternal(key, member) }
func (t *txDB) SetCard(key string) (int, error) { return t.db.setCardInternal(key) }
func (t *txDB) SetPop(key string, count int) ([]string, error) { return t.db.setPopInternal(key, count) }
func (t *txDB) SetRandMember(key string, count int) ([]string, error) { return t.db.setRandMemberInternal(key, count) }
func (t *txDB) SetMove(source, destination, member string) (int, error) { return t.db.setMoveInternal(source, destination, member) }
func (t *txDB) SetInter(keys []string) ([]string, error) { return t.db.setInterInternal(keys) }
func (t *txDB) SetUnion(keys []string) ([]string, error) { return t.db.setUnionInternal(keys) }
func (t *txDB) SetDiff(keys []string) ([]string, error) { return t.db.setDiffInternal(keys) }
func (t *txDB) SetInterStore(destination string, keys []string) (int, error) { return t.db.setInterStoreInternal(destination, keys) }
func (t *txDB) SetUnionStore(destination string, keys []string) (int, error) { return t.db.setUnionStoreInternal(destination, keys) }
func (t *txDB) SetDiffStore(destination string, keys []string) (int, error) { return t.db.setDiffStoreInternal(destination, keys) }

func (t *txDB) ZSetAdd(key string, score float64, member string) (int, error) { return t.db.zsetAddInternal(key, score, member) }
func (t *txDB) ZSetRem(key string, member string) (int, error) { return t.db.zsetRemInternal(key, member) }
func (t *txDB) ZSetScore(key string, member string) (float64, error) { return t.db.zsetScoreInternal(key, member) }
func (t *txDB) ZSetRank(key string, member string, reverse bool) (int, error) { return t.db.zsetRankInternal(key, member, reverse) }
func (t *txDB) ZSetRange(key string, start, stop int, reverse bool) ([]ZSetMember, error) { return t.db.zsetRangeInternal(key, start, stop, reverse) }
func (t *txDB) ZSetCard(key string) (int, error) { return t.db.zsetCardInternal(key) }
func (t *txDB) ZSetCount(key string, min, max float64) (int, error) { return t.db.zsetCountInternal(key, min, max) }

func (t *txDB) DequePushFront(key string, values []string) (int, error) { return t.db.dequePushFrontInternal(key, values) }
func (t *txDB) DequePushBack(key string, values []string) (int, error) { return t.db.dequePushBackInternal(key, values) }
func (t *txDB) DequePopFront(key string) (string, error) { return t.db.dequePopFrontInternal(key) }
func (t *txDB) DequePopBack(key string) (string, error) { return t.db.dequePopBackInternal(key) }
func (t *txDB) DequeLen(key string) (int, error) { return t.db.dequeLenInternal(key) }

func (t *txDB) PQPush(key string, priority float64, member string) (int, error) { return t.db.pqPushInternal(key, priority, member) }
func (t *txDB) PQPop(key string) (PQNode, error) { return t.db.pqPopInternal(key) }
func (t *txDB) PQLen(key string) (int, error) { return t.db.pqLenInternal(key) }

// GetVersion returns the current version of a key.
func (db *Database) GetVersion(key string) int64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.getVersionInternal(key)
}

func (db *Database) getVersionInternal(key string) int64 {
	val, exists := db.data[key]
	if !exists {
		return 0 // Non-existent key has version 0
	}
	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		return 0 // Expired key is treated as missing
	}
	return val.Version
}

// -----------------------------------------------------------------------------
// List Internal Methods
// -----------------------------------------------------------------------------

func (db *Database) getList(key string, create bool) (*QuickList, error) {
	val, exists := db.data[key]
	if !exists {
		if !create {
			return nil, ErrNotFound
		}
		ql := NewQuickList()
		db.data[key] = Value{
			Type:       TypeList,
			Data:       ql,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.stats.TotalKeys.Add(1)
			db.incrementTypeKeyCount(TypeList)
		}
		return ql, nil
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		if !create {
			return nil, ErrNotFound
		}
		ql := NewQuickList()
		db.data[key] = Value{
			Type:       TypeList,
			Data:       ql,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.decrementTypeKeyCount(val.Type)
			db.incrementTypeKeyCount(TypeList)
		}
		return ql, nil
	}

	if val.Type != TypeList {
		return nil, ErrWrongType
	}

	updateAccess(val.AccessMeta)
	return val.Data.(*QuickList), nil
}

func (db *Database) listPushInternal(key string, values []string, front bool) (int, error) {
	ql, err := db.getList(key, true)
	if err != nil {
		return 0, err
	}
	
	oldSize := ql.MemorySize()
	for _, v := range values {
		if front {
			ql.PushFront(v)
		} else {
			ql.PushBack(v)
		}
	}
	newSize := ql.MemorySize()
	
	db.EvictMgr.AddMemory(int64(newSize - oldSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val
	
	return ql.Len(), nil
}

func (db *Database) listPopInternal(key string, front bool) (string, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return "", err
	}
	
	oldSize := ql.MemorySize()
	var res string
	var ok bool
	if front {
		res, ok = ql.PopFront()
	} else {
		res, ok = ql.PopBack()
	}
	
	if !ok {
		return "", ErrNotFound
	}
	
	newSize := ql.MemorySize()
	db.EvictMgr.SubMemory(int64(oldSize - newSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	
	if ql.Len() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}
	
	return res, nil
}

func (db *Database) listLenInternal(key string) (int, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return 0, err
	}
	return ql.Len(), nil
}

func (db *Database) listRangeInternal(key string, start, stop int) ([]string, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return nil, err
	}
	return ql.Range(start, stop), nil
}

func (db *Database) listIndexInternal(key string, index int) (string, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return "", err
	}
	val, ok := ql.Index(index)
	if !ok {
		return "", ErrNotFound
	}
	return val, nil
}

func (db *Database) listSetInternal(key string, index int, value string) error {
	ql, err := db.getList(key, false)
	if err != nil {
		return err
	}
	
	oldSize := ql.MemorySize()
	ok := ql.Set(index, value)
	if !ok {
		return errors.New("ERR index out of range")
	}
	
	newSize := ql.MemorySize()
	diff := int64(newSize - oldSize)
	if diff > 0 {
		db.EvictMgr.AddMemory(diff)
	} else {
		db.EvictMgr.SubMemory(-diff)
	}
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val
	return nil
}

func (db *Database) listInsertInternal(key string, pivot, value string, after bool) (int, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return 0, err
	}
	
	oldSize := ql.MemorySize()
	idx := ql.Insert(pivot, value, after)
	if idx == -1 {
		return -1, nil // Redis returns -1 if pivot not found
	}
	
	newSize := ql.MemorySize()
	db.EvictMgr.AddMemory(int64(newSize - oldSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val
	return ql.Len(), nil
}

func (db *Database) listRemInternal(key string, count int, value string) (int, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return 0, err
	}
	
	oldSize := ql.MemorySize()
	removed := ql.Remove(count, value)
	if removed == 0 {
		return 0, nil
	}
	
	newSize := ql.MemorySize()
	db.EvictMgr.SubMemory(int64(oldSize - newSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	
	if ql.Len() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}
	
	return removed, nil
}

func (db *Database) listTrimInternal(key string, start, stop int) error {
	ql, err := db.getList(key, false)
	if err != nil {
		return err
	}
	
	oldSize := ql.MemorySize()
	ql.Trim(start, stop)
	
	newSize := ql.MemorySize()
	db.EvictMgr.SubMemory(int64(oldSize - newSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	
	if ql.Len() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}
	
	return nil
}

func (db *Database) listPosInternal(key string, value string) (int, error) {
	ql, err := db.getList(key, false)
	if err != nil {
		return 0, err
	}
	idx := ql.Pos(value)
	if idx == -1 {
		return 0, ErrNotFound
	}
	return idx, nil
}

// ExecuteTx executes a function exclusively holding the write lock.
// It yields a DBEngine that performs operations without attempting to re-lock.
func (db *Database) ExecuteTx(fn func(tx DBEngine)) {
	db.mu.Lock()
	defer db.mu.Unlock()

	tx := &txDB{db: db}
	fn(tx)
}

// -----------------------------------------------------------------------------
// Exported List wrappers
// -----------------------------------------------------------------------------

func (db *Database) ListPush(key string, values []string, front bool) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.listPushInternal(key, values, front)
}

func (db *Database) ListPop(key string, front bool) (string, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.listPopInternal(key, front)
}

func (db *Database) ListLen(key string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.listLenInternal(key)
}

func (db *Database) ListRange(key string, start, stop int) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.listRangeInternal(key, start, stop)
}

func (db *Database) ListIndex(key string, index int) (string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.listIndexInternal(key, index)
}

func (db *Database) ListSet(key string, index int, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.listSetInternal(key, index, value)
}

func (db *Database) ListInsert(key string, pivot, value string, after bool) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.listInsertInternal(key, pivot, value, after)
}

func (db *Database) ListRem(key string, count int, value string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.listRemInternal(key, count, value)
}

func (db *Database) ListTrim(key string, start, stop int) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.listTrimInternal(key, start, stop)
}

func (db *Database) ListPos(key string, value string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.listPosInternal(key, value)
}

// -----------------------------------------------------------------------------
// Set Internal Methods
// -----------------------------------------------------------------------------

func (db *Database) getSet(key string, create bool) (*Set, error) {
	val, exists := db.data[key]
	if !exists {
		if !create {
			return nil, ErrNotFound
		}
		set := NewSet()
		db.data[key] = Value{
			Type:       TypeSet,
			Data:       set,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.stats.TotalKeys.Add(1)
			db.incrementTypeKeyCount(TypeSet)
		}
		return set, nil
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		if !create {
			return nil, ErrNotFound
		}
		set := NewSet()
		db.data[key] = Value{
			Type:       TypeSet,
			Data:       set,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.decrementTypeKeyCount(val.Type)
			db.incrementTypeKeyCount(TypeSet)
		}
		return set, nil
	}

	if val.Type != TypeSet {
		return nil, ErrWrongType
	}

	updateAccess(val.AccessMeta)
	return val.Data.(*Set), nil
}

func (db *Database) setAddInternal(key string, members []string) (int, error) {
	set, err := db.getSet(key, true)
	if err != nil {
		return 0, err
	}
	
	oldSize := set.MemorySize()
	added := set.Add(members...)
	newSize := set.MemorySize()
	
	db.EvictMgr.AddMemory(int64(newSize - oldSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val
	
	return added, nil
}

func (db *Database) setRemInternal(key string, members []string) (int, error) {
	set, err := db.getSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	
	oldSize := set.MemorySize()
	removed := set.Remove(members...)
	newSize := set.MemorySize()
	
	db.EvictMgr.SubMemory(int64(oldSize - newSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	
	if set.Size() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}
	
	return removed, nil
}

func (db *Database) setMembersInternal(key string) ([]string, error) {
	set, err := db.getSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	return set.Members(), nil
}

func (db *Database) setIsMemberInternal(key string, member string) (int, error) {
	set, err := db.getSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	if set.Contains(member) {
		return 1, nil
	}
	return 0, nil
}

func (db *Database) setCardInternal(key string) (int, error) {
	set, err := db.getSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	return set.Size(), nil
}

func (db *Database) setPopInternal(key string, count int) ([]string, error) {
	set, err := db.getSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return nil, nil
		}
		return nil, err
	}

	oldSize := set.MemorySize()
	res := make([]string, 0, count)
	
	for i := 0; i < count; i++ {
		if member, ok := set.Pop(); ok {
			res = append(res, member)
		} else {
			break
		}
	}
	
	newSize := set.MemorySize()
	db.EvictMgr.SubMemory(int64(oldSize - newSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	
	if set.Size() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}
	
	return res, nil
}

func (db *Database) setRandMemberInternal(key string, count int) ([]string, error) {
	set, err := db.getSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	return set.Random(count), nil
}

func (db *Database) setMoveInternal(source, destination, member string) (int, error) {
	srcSet, err := db.getSet(source, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}

	if !srcSet.Contains(member) {
		return 0, nil
	}

	// Remove from source
	oldSrcSize := srcSet.MemorySize()
	srcSet.Remove(member)
	newSrcSize := srcSet.MemorySize()
	db.EvictMgr.SubMemory(int64(oldSrcSize - newSrcSize))

	srcVal := db.data[source]
	srcVal.Size = int64(newSrcSize)
	srcVal.Version = db.nextVersion()
	if srcSet.Size() == 0 {
		db.EvictMgr.SubMemory(srcVal.Size)
		delete(db.data, source)
	} else {
		db.data[source] = srcVal
	}

	// Add to destination
	dstSet, err := db.getSet(destination, true)
	if err != nil {
		return 0, err
	}
	oldDstSize := dstSet.MemorySize()
	dstSet.Add(member)
	newDstSize := dstSet.MemorySize()
	
	db.EvictMgr.AddMemory(int64(newDstSize - oldDstSize))
	dstVal := db.data[destination]
	dstVal.Size = int64(newDstSize)
	dstVal.Version = db.nextVersion()
	db.data[destination] = dstVal

	return 1, nil
}

func (db *Database) collectSets(keys []string) ([]*Set, error) {
	sets := make([]*Set, 0, len(keys))
	for _, key := range keys {
		set, err := db.getSet(key, false)
		if err != nil && err != ErrNotFound {
			return nil, err
		}
		if err == nil {
			sets = append(sets, set)
		} else {
			sets = append(sets, NewSet()) // Empty set for missing keys
		}
	}
	return sets, nil
}

func (db *Database) setInterInternal(keys []string) ([]string, error) {
	sets, err := db.collectSets(keys)
	if err != nil {
		return nil, err
	}
	resSet := Intersection(sets...)
	return resSet.Members(), nil
}

func (db *Database) setUnionInternal(keys []string) ([]string, error) {
	sets, err := db.collectSets(keys)
	if err != nil {
		return nil, err
	}
	resSet := Union(sets...)
	return resSet.Members(), nil
}

func (db *Database) setDiffInternal(keys []string) ([]string, error) {
	sets, err := db.collectSets(keys)
	if err != nil {
		return nil, err
	}
	resSet := Difference(sets...)
	return resSet.Members(), nil
}

func (db *Database) storeSetInternal(destination string, resSet *Set) (int, error) {
	// If destination already exists, we overwrite it (and decrement its memory footprint first)
	if oldVal, exists := db.data[destination]; exists {
		if oldVal.ExpiresAt > 0 && time.Now().UnixMilli() >= oldVal.ExpiresAt {
			// Expired, do nothing
		} else {
			db.EvictMgr.SubMemory(oldVal.Size)
		}
	}

	if resSet.Size() == 0 {
		delete(db.data, destination)
		return 0, nil
	}

	size := resSet.MemorySize()
	db.EvictMgr.AddMemory(int64(size))

	db.data[destination] = Value{
		Type:       TypeSet,
		Data:       resSet,
		Size:       int64(size),
		AccessMeta: &atomic.Uint64{},
		Version:    db.nextVersion(),
	}
	db.data[destination].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
	
	return resSet.Size(), nil
}

func (db *Database) setInterStoreInternal(destination string, keys []string) (int, error) {
	sets, err := db.collectSets(keys)
	if err != nil {
		return 0, err
	}
	return db.storeSetInternal(destination, Intersection(sets...))
}

func (db *Database) setUnionStoreInternal(destination string, keys []string) (int, error) {
	sets, err := db.collectSets(keys)
	if err != nil {
		return 0, err
	}
	return db.storeSetInternal(destination, Union(sets...))
}

func (db *Database) setDiffStoreInternal(destination string, keys []string) (int, error) {
	sets, err := db.collectSets(keys)
	if err != nil {
		return 0, err
	}
	return db.storeSetInternal(destination, Difference(sets...))
}

// -----------------------------------------------------------------------------
// Exported Set wrappers
// -----------------------------------------------------------------------------

func (db *Database) SetAdd(key string, members []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setAddInternal(key, members)
}
func (db *Database) SetRem(key string, members []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setRemInternal(key, members)
}
func (db *Database) SetMembers(key string) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setMembersInternal(key)
}
func (db *Database) SetIsMember(key string, member string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setIsMemberInternal(key, member)
}
func (db *Database) SetCard(key string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setCardInternal(key)
}
func (db *Database) SetPop(key string, count int) ([]string, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setPopInternal(key, count)
}
func (db *Database) SetRandMember(key string, count int) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setRandMemberInternal(key, count)
}
func (db *Database) SetMove(source, destination, member string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setMoveInternal(source, destination, member)
}
func (db *Database) SetInter(keys []string) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setInterInternal(keys)
}
func (db *Database) SetUnion(keys []string) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setUnionInternal(keys)
}
func (db *Database) SetDiff(keys []string) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.setDiffInternal(keys)
}
func (db *Database) SetInterStore(destination string, keys []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setInterStoreInternal(destination, keys)
}
func (db *Database) SetUnionStore(destination string, keys []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setUnionStoreInternal(destination, keys)
}
func (db *Database) SetDiffStore(destination string, keys []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.setDiffStoreInternal(destination, keys)
}

// -----------------------------------------------------------------------------
// ZSet Internal Methods
// -----------------------------------------------------------------------------

func (db *Database) getZSet(key string, create bool) (*ZSet, error) {
	val, exists := db.data[key]
	if !exists {
		if !create {
			return nil, ErrNotFound
		}
		zset := NewZSet()
		db.data[key] = Value{
			Type:       TypeZSet,
			Data:       zset,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.stats.TotalKeys.Add(1)
			db.incrementTypeKeyCount(TypeZSet)
		}
		return zset, nil
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		if !create {
			return nil, ErrNotFound
		}
		zset := NewZSet()
		db.data[key] = Value{
			Type:       TypeZSet,
			Data:       zset,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.decrementTypeKeyCount(val.Type)
			db.incrementTypeKeyCount(TypeZSet)
		}
		return zset, nil
	}

	if val.Type != TypeZSet {
		return nil, ErrWrongType
	}

	updateAccess(val.AccessMeta)
	return val.Data.(*ZSet), nil
}

func (db *Database) zsetAddInternal(key string, score float64, member string) (int, error) {
	zset, err := db.getZSet(key, true)
	if err != nil {
		return 0, err
	}
	
	oldSize := zset.MemorySize()
	added := zset.Add(score, member)
	newSize := zset.MemorySize()
	
	db.EvictMgr.AddMemory(int64(newSize - oldSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val
	
	if added {
		return 1, nil
	}
	return 0, nil
}

func (db *Database) zsetRemInternal(key string, member string) (int, error) {
	zset, err := db.getZSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	
	oldSize := zset.MemorySize()
	removed := zset.Remove(member)
	newSize := zset.MemorySize()
	
	db.EvictMgr.SubMemory(int64(oldSize - newSize))
	
	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	
	if zset.Card() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}
	
	if removed {
		return 1, nil
	}
	return 0, nil
}

func (db *Database) zsetScoreInternal(key string, member string) (float64, error) {
	zset, err := db.getZSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, ErrNotFound
		}
		return 0, err
	}
	score, exists := zset.Score(member)
	if !exists {
		return 0, ErrNotFound
	}
	return score, nil
}

func (db *Database) zsetRankInternal(key string, member string, reverse bool) (int, error) {
	zset, err := db.getZSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, ErrNotFound
		}
		return 0, err
	}
	var rank int
	var exists bool
	if reverse {
		rank, exists = zset.RevRank(member)
	} else {
		rank, exists = zset.Rank(member)
	}
	if !exists {
		return 0, ErrNotFound
	}
	return rank, nil
}

func (db *Database) zsetRangeInternal(key string, start, stop int, reverse bool) ([]ZSetMember, error) {
	zset, err := db.getZSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	if reverse {
		return zset.RevRange(start, stop), nil
	}
	return zset.Range(start, stop), nil
}

func (db *Database) zsetCardInternal(key string) (int, error) {
	zset, err := db.getZSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	return zset.Card(), nil
}

func (db *Database) zsetCountInternal(key string, min, max float64) (int, error) {
	zset, err := db.getZSet(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	return zset.Count(min, max), nil
}

// Exported ZSet wrappers

func (db *Database) ZSetAdd(key string, score float64, member string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.zsetAddInternal(key, score, member)
}

func (db *Database) ZSetRem(key string, member string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.zsetRemInternal(key, member)
}

func (db *Database) ZSetScore(key string, member string) (float64, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.zsetScoreInternal(key, member)
}

func (db *Database) ZSetRank(key string, member string, reverse bool) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.zsetRankInternal(key, member, reverse)
}

func (db *Database) ZSetRange(key string, start, stop int, reverse bool) ([]ZSetMember, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.zsetRangeInternal(key, start, stop, reverse)
}

func (db *Database) ZSetCard(key string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.zsetCardInternal(key)
}

func (db *Database) ZSetCount(key string, min, max float64) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.zsetCountInternal(key, min, max)
}

// -----------------------------------------------------------------------------
// Deque Internal Methods
// -----------------------------------------------------------------------------

func (db *Database) getDeque(key string, create bool) (*Deque, error) {
	val, exists := db.data[key]
	if !exists {
		if !create {
			return nil, ErrNotFound
		}
		dq := NewDeque()
		db.data[key] = Value{
			Type:       TypeDeque,
			Data:       dq,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.stats.TotalKeys.Add(1)
			db.incrementTypeKeyCount(TypeDeque)
		}
		return dq, nil
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		if !create {
			return nil, ErrNotFound
		}
		dq := NewDeque()
		db.data[key] = Value{
			Type:       TypeDeque,
			Data:       dq,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.decrementTypeKeyCount(val.Type)
			db.incrementTypeKeyCount(TypeDeque)
		}
		return dq, nil
	}

	if val.Type != TypeDeque {
		return nil, ErrWrongType
	}

	updateAccess(val.AccessMeta)
	return val.Data.(*Deque), nil
}

func (db *Database) dequePushFrontInternal(key string, values []string) (int, error) {
	dq, err := db.getDeque(key, true)
	if err != nil {
		return 0, err
	}

	oldSize := dq.MemorySize()
	for _, val := range values {
		dq.PushFront(val)
	}
	newSize := dq.MemorySize()

	db.EvictMgr.AddMemory(int64(newSize - oldSize))

	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val

	return dq.Len(), nil
}

func (db *Database) dequePushBackInternal(key string, values []string) (int, error) {
	dq, err := db.getDeque(key, true)
	if err != nil {
		return 0, err
	}

	oldSize := dq.MemorySize()
	for _, val := range values {
		dq.PushBack(val)
	}
	newSize := dq.MemorySize()

	db.EvictMgr.AddMemory(int64(newSize - oldSize))

	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val

	return dq.Len(), nil
}

func (db *Database) dequePopFrontInternal(key string) (string, error) {
	dq, err := db.getDeque(key, false)
	if err != nil {
		return "", err
	}

	oldSize := dq.MemorySize()
	valStr, err := dq.PopFront()
	if err != nil {
		return "", err
	}
	newSize := dq.MemorySize()

	db.EvictMgr.SubMemory(int64(oldSize - newSize))

	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()

	if dq.Len() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}

	return valStr, nil
}

func (db *Database) dequePopBackInternal(key string) (string, error) {
	dq, err := db.getDeque(key, false)
	if err != nil {
		return "", err
	}

	oldSize := dq.MemorySize()
	valStr, err := dq.PopBack()
	if err != nil {
		return "", err
	}
	newSize := dq.MemorySize()

	db.EvictMgr.SubMemory(int64(oldSize - newSize))

	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()

	if dq.Len() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}

	return valStr, nil
}

func (db *Database) dequeLenInternal(key string) (int, error) {
	dq, err := db.getDeque(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	return dq.Len(), nil
}

// Exported Deque wrappers

func (db *Database) DequePushFront(key string, values []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.dequePushFrontInternal(key, values)
}

func (db *Database) DequePushBack(key string, values []string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.dequePushBackInternal(key, values)
}

func (db *Database) DequePopFront(key string) (string, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.dequePopFrontInternal(key)
}

func (db *Database) DequePopBack(key string) (string, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.dequePopBackInternal(key)
}

func (db *Database) DequeLen(key string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.dequeLenInternal(key)
}

// -----------------------------------------------------------------------------
// Priority Queue Internal Methods
// -----------------------------------------------------------------------------

func (db *Database) getPQ(key string, create bool) (*PriorityQueue, error) {
	val, exists := db.data[key]
	if !exists {
		if !create {
			return nil, ErrNotFound
		}
		pq := NewPriorityQueue()
		db.data[key] = Value{
			Type:       TypePQ,
			Data:       pq,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.stats.TotalKeys.Add(1)
			db.incrementTypeKeyCount(TypePQ)
		}
		return pq, nil
	}

	if val.ExpiresAt > 0 && time.Now().UnixMilli() >= val.ExpiresAt {
		if !create {
			return nil, ErrNotFound
		}
		pq := NewPriorityQueue()
		db.data[key] = Value{
			Type:       TypePQ,
			Data:       pq,
			AccessMeta: &atomic.Uint64{},
			Version:    db.nextVersion(),
		}
		db.data[key].AccessMeta.Store(packMeta(time.Now().Unix(), 1))
		if db.stats != nil {
			db.decrementTypeKeyCount(val.Type)
			db.incrementTypeKeyCount(TypePQ)
		}
		return pq, nil
	}

	if val.Type != TypePQ {
		return nil, ErrWrongType
	}

	updateAccess(val.AccessMeta)
	return val.Data.(*PriorityQueue), nil
}

func (db *Database) pqPushInternal(key string, priority float64, member string) (int, error) {
	pq, err := db.getPQ(key, true)
	if err != nil {
		return 0, err
	}

	oldSize := pq.MemorySize()
	pq.Push(priority, member)
	newSize := pq.MemorySize()

	db.EvictMgr.AddMemory(int64(newSize - oldSize))

	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()
	db.data[key] = val

	return pq.Len(), nil
}

func (db *Database) pqPopInternal(key string) (PQNode, error) {
	pq, err := db.getPQ(key, false)
	if err != nil {
		return PQNode{}, err
	}

	oldSize := pq.MemorySize()
	node, err := pq.Pop()
	if err != nil {
		return PQNode{}, err
	}
	newSize := pq.MemorySize()

	db.EvictMgr.SubMemory(int64(oldSize - newSize))

	val := db.data[key]
	val.Size = int64(newSize)
	val.Version = db.nextVersion()

	if pq.Len() == 0 {
		db.EvictMgr.SubMemory(val.Size)
		delete(db.data, key)
	} else {
		db.data[key] = val
	}

	return node, nil
}

func (db *Database) pqLenInternal(key string) (int, error) {
	pq, err := db.getPQ(key, false)
	if err != nil {
		if err == ErrNotFound {
			return 0, nil
		}
		return 0, err
	}
	return pq.Len(), nil
}

// Exported PQ wrappers

func (db *Database) PQPush(key string, priority float64, member string) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.pqPushInternal(key, priority, member)
}

func (db *Database) PQPop(key string) (PQNode, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.pqPopInternal(key)
}

func (db *Database) PQLen(key string) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.pqLenInternal(key)
}

func (db *Database) incrementTypeKeyCount(t DataType) {
	if db.stats == nil {
		return
	}
	switch t {
	case TypeString:
		db.stats.StringKeys.Add(1)
	case TypeList:
		db.stats.ListKeys.Add(1)
	case TypeHash:
		db.stats.HashKeys.Add(1)
	case TypeSet:
		db.stats.SetKeys.Add(1)
	case TypeZSet:
		db.stats.SortedSetKeys.Add(1)
	case TypeDeque:
		db.stats.DequeKeys.Add(1)
	case TypePQ:
		db.stats.PriorityQueueKeys.Add(1)
	}
}

func (db *Database) decrementTypeKeyCount(t DataType) {
	if db.stats == nil {
		return
	}
	switch t {
	case TypeString:
		db.stats.StringKeys.Add(-1)
	case TypeList:
		db.stats.ListKeys.Add(-1)
	case TypeHash:
		db.stats.HashKeys.Add(-1)
	case TypeSet:
		db.stats.SetKeys.Add(-1)
	case TypeZSet:
		db.stats.SortedSetKeys.Add(-1)
	case TypeDeque:
		db.stats.DequeKeys.Add(-1)
	case TypePQ:
		db.stats.PriorityQueueKeys.Add(-1)
	}
}

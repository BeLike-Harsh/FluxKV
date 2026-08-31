package command

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"sync/atomic"
	"time"

	"github.com/harsh/fluxkv/internal/database"
	"github.com/harsh/fluxkv/internal/persistence"
	"github.com/harsh/fluxkv/internal/protocol"
	"github.com/harsh/fluxkv/internal/stats"
)

// Handle processes a parsed command, interacts with the database, and returns a response string.
func Handle(client *Client, cmd *protocol.Command, db database.DBEngine, persister persistence.Manager, statMgr *stats.Manager) string {
	if statMgr != nil && cmd.Name != "MULTI" && cmd.Name != "EXEC" && cmd.Name != "DISCARD" {
		statMgr.TrackCommand(cmd.Name)
	}
	// Transaction Control Commands (Never Queued)
	switch cmd.Name {
	case "MULTI":
		if client.InTransaction {
			return "-ERR MULTI calls can not be nested\r\n"
		}
		client.InTransaction = true
		return "+OK\r\n"
	case "DISCARD":
		if !client.InTransaction {
			return "-ERR DISCARD without MULTI\r\n"
		}
		client.InTransaction = false
		client.Queue = client.Queue[:0]
		client.WatchedKeys = make(map[string]int64) // UNWATCH on DISCARD
		return "+OK\r\n"
	case "EXEC":
		if !client.InTransaction {
			return "-ERR EXEC without MULTI\r\n"
		}
		
		if len(client.Queue) == 0 {
			client.InTransaction = false
			return "*0\r\n" // Empty transaction returns empty array
		}

		fullDB, ok := db.(*database.Database)
		if !ok {
			return "-ERR EXEC calls can not be nested\r\n"
		}

		var abort bool
		responses := make([]string, 0, len(client.Queue))
		
		fullDB.ExecuteTx(func(tx database.DBEngine) {
			// Part 13, 14, 15: Optimistic Concurrency check
			for key, watchedVersion := range client.WatchedKeys {
				if tx.GetVersion(key) != watchedVersion {
					abort = true
					break
				}
			}

			if abort {
				return
			}

			for _, qCmd := range client.Queue {
				// Execute the command using the lock-free tx engine
				dummyClient := NewClient() // prevents nested queuing
				res := Handle(dummyClient, qCmd, tx, persister, statMgr)
				responses = append(responses, res)
			}
		})

		client.InTransaction = false
		client.Queue = client.Queue[:0]
		client.WatchedKeys = make(map[string]int64) // UNWATCH on EXEC

		if abort {
			return "*-1\r\n" // Null array indicates transaction aborted
		}

		// Format as RESP array
		respStr := fmt.Sprintf("*%d\r\n", len(responses))
		for _, r := range responses {
			respStr += r // Each response is already a fully formed RESP string
		}
		
		return respStr
	case "WATCH":
		if client.InTransaction {
			return "-ERR WATCH inside MULTI is not allowed\r\n"
		}
		if len(cmd.Args) == 0 {
			return "-ERR wrong number of arguments for 'WATCH' command\r\n"
		}
		for _, key := range cmd.Args {
			client.WatchedKeys[key] = db.GetVersion(key)
		}
		return "+OK\r\n"
	case "UNWATCH":
		client.WatchedKeys = make(map[string]int64)
		return "+OK\r\n"
	}

	// Part 9: Queue-time Command Validation
	if err := Validate(cmd); err != nil {
		return fmt.Sprintf("-ERR %s\r\n", err.Error())
	}

	// Part 3: Command Queuing
	if client.InTransaction {
		client.Queue = append(client.Queue, cmd)
		return "+QUEUED\r\n"
	}

	// Normal execution (already validated)
	switch cmd.Name {
	case "SET":
		key := cmd.Args[0]
		value := cmd.Args[1]
		if err := db.Set(key, value); err != nil {
			return fmt.Sprintf("-OOM %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return "+OK\r\n"

	case "GET":
		key := cmd.Args[0]
		val, err := db.Get(key)
		if errors.Is(err, database.ErrNotFound) {
			return "$-1\r\n" // Null bulk string indicates key not found
		} else if err != nil {
			return fmt.Sprintf("-%s\r\n", err.Error())
		}
		return fmt.Sprintf("$%d\r\n%s\r\n", len(val), val) // Bulk string response

	case "DEL":
		if db.Del(cmd.Args[0]) {
			persister.AppendCommand(cmd.Name, cmd.Args)
			return ":1\r\n"
		}
		return ":0\r\n"

	case "EXISTS":
		if db.Exists(cmd.Args[0]) {
			return ":1\r\n"
		}
		return ":0\r\n"

	case "KEYS":
		keys := db.Keys()
		resp := fmt.Sprintf("*%d\r\n", len(keys))
		for _, k := range keys {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(k), k)
		}
		return resp

	case "PING":
		if len(cmd.Args) == 0 {
			return "+PONG\r\n"
		}
		return fmt.Sprintf("$%d\r\n%s\r\n", len(cmd.Args[0]), cmd.Args[0])

	case "ECHO":
		return fmt.Sprintf("$%d\r\n%s\r\n", len(cmd.Args[0]), cmd.Args[0])

	case "COMMAND":
		// Stub out the COMMAND command so modern redis-cli doesn't complain during startup
		return "*0\r\n"

	case "QUIT":
		return "+OK\r\n"

	case "EXPIRE":
		seconds, _ := strconv.Atoi(cmd.Args[1])
		if db.Expire(cmd.Args[0], seconds) {
			persister.AppendCommand(cmd.Name, cmd.Args)
			return ":1\r\n"
		}
		return ":0\r\n"

	case "TTL":
		ttl := db.TTL(cmd.Args[0])
		return fmt.Sprintf(":%d\r\n", ttl)

	case "INFO":
		return handleInfo(cmd.Args, db, statMgr)

	case "CONFIG":
		param := strings.ToLower(cmd.Args[1])
		switch param {
		case "max-memory":
			valStr := strconv.FormatInt(db.GetEvictMgr().MaxMemory(), 10)
			return fmt.Sprintf("*2\r\n$10\r\nmax-memory\r\n$%d\r\n%s\r\n", len(valStr), valStr)
		case "maxmemory-policy":
			pol := string(db.GetEvictMgr().Policy())
			return fmt.Sprintf("*2\r\n$16\r\nmaxmemory-policy\r\n$%d\r\n%s\r\n", len(pol), pol)
		default:
			return "-ERR unsupported CONFIG parameter\r\n"
		}

	case "LPUSH", "RPUSH":
		key := cmd.Args[0]
		values := cmd.Args[1:]
		front := cmd.Name == "LPUSH"
		length, err := db.ListPush(key, values, front)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", length)

	case "LPOP", "RPOP":
		key := cmd.Args[0]
		front := cmd.Name == "LPOP"
		val, err := db.ListPop(key, front)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)

	case "LLEN":
		key := cmd.Args[0]
		length, err := db.ListLen(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return ":0\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", length)

	case "LRANGE":
		key := cmd.Args[0]
		start, _ := strconv.Atoi(cmd.Args[1])
		stop, _ := strconv.Atoi(cmd.Args[2])
		vals, err := db.ListRange(key, start, stop)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "*0\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		resp := fmt.Sprintf("*%d\r\n", len(vals))
		for _, v := range vals {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
		}
		return resp

	case "LINDEX":
		key := cmd.Args[0]
		index, _ := strconv.Atoi(cmd.Args[1])
		val, err := db.ListIndex(key, index)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)

	case "LSET":
		key := cmd.Args[0]
		index, _ := strconv.Atoi(cmd.Args[1])
		val := cmd.Args[2]
		err := db.ListSet(key, index, val)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "-ERR no such key\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return "+OK\r\n"

	case "LINSERT":
		key := cmd.Args[0]
		dir := strings.ToUpper(cmd.Args[1])
		pivot := cmd.Args[2]
		val := cmd.Args[3]
		after := dir == "AFTER"
		length, err := db.ListInsert(key, pivot, val, after)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return ":0\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		if length != -1 {
			persister.AppendCommand(cmd.Name, cmd.Args)
		}
		return fmt.Sprintf(":%d\r\n", length)

	case "LREM":
		key := cmd.Args[0]
		count, _ := strconv.Atoi(cmd.Args[1])
		val := cmd.Args[2]
		removed, err := db.ListRem(key, count, val)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return ":0\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", removed)

	case "LTRIM":
		key := cmd.Args[0]
		start, _ := strconv.Atoi(cmd.Args[1])
		stop, _ := strconv.Atoi(cmd.Args[2])
		err := db.ListTrim(key, start, stop)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "+OK\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return "+OK\r\n"

	case "LPOS":
		key := cmd.Args[0]
		val := cmd.Args[1]
		idx, err := db.ListPos(key, val)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "$-1\r\n" // Or null array depending on lpos variation, typically null
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", idx)

	case "SADD", "SREM":
		key := cmd.Args[0]
		members := cmd.Args[1:]
		var count int
		var err error
		if cmd.Name == "SADD" {
			count, err = db.SetAdd(key, members)
		} else {
			count, err = db.SetRem(key, members)
		}
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		if count > 0 {
			persister.AppendCommand(cmd.Name, cmd.Args)
		}
		return fmt.Sprintf(":%d\r\n", count)

	case "SMEMBERS":
		key := cmd.Args[0]
		members, err := db.SetMembers(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, m := range members {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(m), m)
		}
		return resp

	case "SISMEMBER":
		key := cmd.Args[0]
		member := cmd.Args[1]
		exists, err := db.SetIsMember(key, member)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", exists)

	case "SCARD":
		key := cmd.Args[0]
		card, err := db.SetCard(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", card)

	case "SPOP":
		key := cmd.Args[0]
		count := 1
		if len(cmd.Args) == 2 {
			count, _ = strconv.Atoi(cmd.Args[1])
		}
		members, err := db.SetPop(key, count)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		if len(cmd.Args) == 1 {
			if len(members) == 0 {
				return "$-1\r\n"
			}
			persister.AppendCommand(cmd.Name, cmd.Args)
			return fmt.Sprintf("$%d\r\n%s\r\n", len(members[0]), members[0])
		}
		
		if len(members) > 0 {
			persister.AppendCommand(cmd.Name, cmd.Args)
		}
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, m := range members {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(m), m)
		}
		return resp

	case "SRANDMEMBER":
		key := cmd.Args[0]
		count := 1
		if len(cmd.Args) == 2 {
			count, _ = strconv.Atoi(cmd.Args[1])
		}
		members, err := db.SetRandMember(key, count)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		if len(cmd.Args) == 1 {
			if len(members) == 0 {
				return "$-1\r\n"
			}
			return fmt.Sprintf("$%d\r\n%s\r\n", len(members[0]), members[0])
		}
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, m := range members {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(m), m)
		}
		return resp

	case "SMOVE":
		src := cmd.Args[0]
		dst := cmd.Args[1]
		member := cmd.Args[2]
		moved, err := db.SetMove(src, dst, member)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		if moved == 1 {
			persister.AppendCommand(cmd.Name, cmd.Args)
		}
		return fmt.Sprintf(":%d\r\n", moved)

	case "SINTER", "SUNION", "SDIFF":
		keys := cmd.Args
		var members []string
		var err error
		if cmd.Name == "SINTER" {
			members, err = db.SetInter(keys)
		} else if cmd.Name == "SUNION" {
			members, err = db.SetUnion(keys)
		} else {
			members, err = db.SetDiff(keys)
		}
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, m := range members {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(m), m)
		}
		return resp

	case "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE":
		dst := cmd.Args[0]
		keys := cmd.Args[1:]
		var count int
		var err error
		if cmd.Name == "SINTERSTORE" {
			count, err = db.SetInterStore(dst, keys)
		} else if cmd.Name == "SUNIONSTORE" {
			count, err = db.SetUnionStore(dst, keys)
		} else {
			count, err = db.SetDiffStore(dst, keys)
		}
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", count)

	case "SSCAN":
		// SSCAN is technically a cursor based iteration.
		// For simplicity, we just return a 0 cursor and all elements right now.
		key := cmd.Args[0]
		members, err := db.SetMembers(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		
		// If match or count specified we would filter. Since it's a basic DB, return all for now.
		// Format: *2 \r\n $1 \r\n 0 \r\n *N \r\n ... elements ...
		resp := "*2\r\n$1\r\n0\r\n"
		resp += fmt.Sprintf("*%d\r\n", len(members))
		for _, m := range members {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(m), m)
		}
		return resp

	case "ZADD":
		key := cmd.Args[0]
		score, _ := strconv.ParseFloat(cmd.Args[1], 64)
		member := cmd.Args[2]
		count, err := db.ZSetAdd(key, score, member)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", count)

	case "ZREM":
		key := cmd.Args[0]
		member := cmd.Args[1]
		count, err := db.ZSetRem(key, member)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		if count > 0 {
			persister.AppendCommand(cmd.Name, cmd.Args)
		}
		return fmt.Sprintf(":%d\r\n", count)

	case "ZSCORE":
		key := cmd.Args[0]
		member := cmd.Args[1]
		score, err := db.ZSetScore(key, member)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		scoreStr := strconv.FormatFloat(score, 'f', -1, 64)
		return fmt.Sprintf("$%d\r\n%s\r\n", len(scoreStr), scoreStr)

	case "ZRANK", "ZREVRANK":
		key := cmd.Args[0]
		member := cmd.Args[1]
		reverse := cmd.Name == "ZREVRANK"
		rank, err := db.ZSetRank(key, member, reverse)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", rank)

	case "ZRANGE", "ZREVRANGE":
		key := cmd.Args[0]
		start, _ := strconv.Atoi(cmd.Args[1])
		stop, _ := strconv.Atoi(cmd.Args[2])
		reverse := cmd.Name == "ZREVRANGE"
		members, err := db.ZSetRange(key, start, stop, reverse)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) {
				return "*0\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, m := range members {
			resp += fmt.Sprintf("$%d\r\n%s\r\n", len(m.Member), m.Member)
		}
		return resp

	case "ZCARD":
		key := cmd.Args[0]
		card, err := db.ZSetCard(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", card)

	case "ZCOUNT":
		key := cmd.Args[0]
		min, _ := strconv.ParseFloat(cmd.Args[1], 64)
		max, _ := strconv.ParseFloat(cmd.Args[2], 64)
		count, err := db.ZSetCount(key, min, max)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", count)

	case "GEOADD":
		key := cmd.Args[0]
		var added int
		for i := 1; i < len(cmd.Args); i += 3 {
			lon, _ := strconv.ParseFloat(cmd.Args[i], 64)
			lat, _ := strconv.ParseFloat(cmd.Args[i+1], 64)
			member := cmd.Args[i+2]
			hash := database.EncodeGeohash(lon, lat)
			count, err := db.ZSetAdd(key, float64(hash), member)
			if err != nil {
				if errors.Is(err, database.ErrWrongType) {
					return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
				}
				return fmt.Sprintf("-ERR %v\r\n", err)
			}
			added += count
		}
		if added > 0 {
			persister.AppendCommand(cmd.Name, cmd.Args)
		}
		return fmt.Sprintf(":%d\r\n", added)

	case "GEODIST":
		key := cmd.Args[0]
		m1 := cmd.Args[1]
		m2 := cmd.Args[2]
		unit := "m"
		if len(cmd.Args) == 4 {
			unit = strings.ToLower(cmd.Args[3])
		}

		score1, err1 := db.ZSetScore(key, m1)
		score2, err2 := db.ZSetScore(key, m2)

		if err1 != nil || err2 != nil {
			if errors.Is(err1, database.ErrWrongType) || errors.Is(err2, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			// One or both members missing
			return "$-1\r\n"
		}

		lon1, lat1 := database.DecodeGeohash(uint64(score1))
		lon2, lat2 := database.DecodeGeohash(uint64(score2))
		dist := database.HaversineDistance(lon1, lat1, lon2, lat2)

		switch unit {
		case "km":
			dist /= 1000.0
		case "mi":
			dist /= 1609.34
		case "ft":
			dist /= 0.3048
		}

		distStr := strconv.FormatFloat(dist, 'f', 4, 64)
		return fmt.Sprintf("$%d\r\n%s\r\n", len(distStr), distStr)

	case "GEOPOS":
		key := cmd.Args[0]
		members := cmd.Args[1:]
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, member := range members {
			score, err := db.ZSetScore(key, member)
			if err != nil {
				if errors.Is(err, database.ErrWrongType) {
					return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
				}
				resp += "$-1\r\n" // null
			} else {
				lon, lat := database.DecodeGeohash(uint64(score))
				lonStr := strconv.FormatFloat(lon, 'f', 6, 64)
				latStr := strconv.FormatFloat(lat, 'f', 6, 64)
				resp += fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(lonStr), lonStr, len(latStr), latStr)
			}
		}
		return resp

	case "GEOHASH":
		key := cmd.Args[0]
		members := cmd.Args[1:]
		resp := fmt.Sprintf("*%d\r\n", len(members))
		for _, member := range members {
			score, err := db.ZSetScore(key, member)
			if err != nil {
				if errors.Is(err, database.ErrWrongType) {
					return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
				}
				resp += "$-1\r\n"
			} else {
				hashStr := database.GeohashToBase32(uint64(score))
				resp += fmt.Sprintf("$%d\r\n%s\r\n", len(hashStr), hashStr)
			}
		}
		return resp

	case "DQPUSHFRONT":
		key := cmd.Args[0]
		values := cmd.Args[1:]
		length, err := db.DequePushFront(key, values)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", length)

	case "DQPUSHBACK":
		key := cmd.Args[0]
		values := cmd.Args[1:]
		length, err := db.DequePushBack(key, values)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", length)

	case "DQPOPFRONT":
		key := cmd.Args[0]
		val, err := db.DequePopFront(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) || errors.Is(err, database.ErrDequeEmpty) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)

	case "DQPOPBACK":
		key := cmd.Args[0]
		val, err := db.DequePopBack(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) || errors.Is(err, database.ErrDequeEmpty) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)

	case "DQLEN":
		key := cmd.Args[0]
		length, err := db.DequeLen(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", length)

	case "PQPUSH":
		key := cmd.Args[0]
		priority, _ := strconv.ParseFloat(cmd.Args[1], 64)
		member := cmd.Args[2]
		length, err := db.PQPush(key, priority, member)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		return fmt.Sprintf(":%d\r\n", length)

	case "PQPOP":
		key := cmd.Args[0]
		node, err := db.PQPop(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			if errors.Is(err, database.ErrNotFound) || errors.Is(err, database.ErrPQEmpty) {
				return "$-1\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		persister.AppendCommand(cmd.Name, cmd.Args)
		
		// Return array: [member, priority]
		priStr := strconv.FormatFloat(node.Priority, 'f', -1, 64)
		return fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(node.Member), node.Member, len(priStr), priStr)

	case "PQLEN":
		key := cmd.Args[0]
		length, err := db.PQLen(key)
		if err != nil {
			if errors.Is(err, database.ErrWrongType) {
				return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
			}
			return fmt.Sprintf("-ERR %v\r\n", err)
		}
		return fmt.Sprintf(":%d\r\n", length)

	default:
		return fmt.Sprintf("-ERR unknown command '%s'\r\n", cmd.Name)
	}
}

func handleInfo(args []string, db database.DBEngine, statMgr *stats.Manager) string {
	section := "ALL"
	if len(args) > 0 {
		section = strings.ToUpper(args[0])
	}

	fullDB, ok := db.(*database.Database)
	if !ok {
		return "-ERR internal error\r\n"
	}

	var sb strings.Builder
	
	if section == "SERVER" || section == "ALL" {
		sb.WriteString("# Server\r\n")
		sb.WriteString("fluxkv_version:1.0.0\r\n")
		if statMgr != nil {
			sb.WriteString(fmt.Sprintf("uptime_in_seconds:%d\r\n", int64(time.Since(statMgr.StartedAt).Seconds())))
			sb.WriteString(fmt.Sprintf("uptime_in_days:%d\r\n", int64(time.Since(statMgr.StartedAt).Hours()/24)))
		}
		sb.WriteString("\r\n")
	}

	if section == "CLIENTS" || section == "ALL" {
		sb.WriteString("# Clients\r\n")
		if statMgr != nil {
			sb.WriteString(fmt.Sprintf("connected_clients:%d\r\n", statMgr.ConnectedClients.Load()))
		}
		sb.WriteString("\r\n")
	}

	if section == "MEMORY" || section == "ALL" {
		sb.WriteString("# Memory\r\n")
		evictMgr := fullDB.GetEvictMgr()
		if evictMgr != nil {
			used := evictMgr.UsedMemory()
			max := evictMgr.MaxMemory()
			sb.WriteString(fmt.Sprintf("used_memory:%d\r\n", used))
			sb.WriteString(fmt.Sprintf("maxmemory:%d\r\n", max))
		}
		sb.WriteString("\r\n")
	}

	if section == "PERSISTENCE" || section == "ALL" {
		sb.WriteString("# Persistence\r\n")
		if statMgr != nil {
			sb.WriteString(fmt.Sprintf("rdb_changes_since_last_save:%d\r\n", statMgr.RDBSaveCount.Load()))
			sb.WriteString(fmt.Sprintf("rdb_last_save_time:%d\r\n", statMgr.LastRDBSave.Load()))
		}
		sb.WriteString("\r\n")
	}

	if section == "STATS" || section == "ALL" {
		sb.WriteString("# Stats\r\n")
		if statMgr != nil {
			sb.WriteString(fmt.Sprintf("total_connections_received:%d\r\n", statMgr.TotalConnections.Load()))
			sb.WriteString(fmt.Sprintf("total_commands_processed:%d\r\n", statMgr.CommandsProcessed.Load()))
			sb.WriteString(fmt.Sprintf("expired_keys:%d\r\n", statMgr.ExpiredKeys.Load()))
			
			evictMgr := fullDB.GetEvictMgr()
			if evictMgr != nil {
				sb.WriteString(fmt.Sprintf("evicted_keys:%d\r\n", evictMgr.EvictedKeys()))
			}
		}
		sb.WriteString("\r\n")
	}

	if section == "KEYSPACE" || section == "ALL" || section == "DATABASE" {
		sb.WriteString("# Keyspace\r\n")
		if statMgr != nil {
			sb.WriteString(fmt.Sprintf("db0:keys=%d,expires=%d,string=%d,hash=%d,list=%d,set=%d,zset=%d,deque=%d,pq=%d\r\n", 
				statMgr.TotalKeys.Load(), 
				statMgr.ExpiredKeys.Load(),
				statMgr.StringKeys.Load(),
				statMgr.HashKeys.Load(),
				statMgr.ListKeys.Load(),
				statMgr.SetKeys.Load(),
				statMgr.SortedSetKeys.Load(),
				statMgr.DequeKeys.Load(),
				statMgr.PriorityQueueKeys.Load()))
		}
		sb.WriteString("\r\n")
	}

	if section == "COMMANDSTATS" || section == "ALL" {
		sb.WriteString("# Commandstats\r\n")
		if statMgr != nil {
			statMgr.CommandStats.Range(func(key, value any) bool {
				cmdName := key.(string)
				count := value.(*atomic.Int64).Load()
				sb.WriteString(fmt.Sprintf("cmdstat_%s:calls=%d\r\n", strings.ToLower(cmdName), count))
				return true
			})
		}
		sb.WriteString("\r\n")
	}

	res := sb.String()
	return fmt.Sprintf("$%d\r\n%s\r\n", len(res), res)
}

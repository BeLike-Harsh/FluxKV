package command

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/harsh/fluxkv/internal/protocol"
)

// Validate performs basic syntax and argument checks on a command.
// This is used for queue-time error detection during transactions.
func Validate(cmd *protocol.Command) error {
	switch cmd.Name {
	case "SET":
		if len(cmd.Args) != 2 {
			return errors.New("wrong number of arguments for 'SET' command")
		}
	case "GET", "DEL", "EXISTS", "TTL":
		if len(cmd.Args) != 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "KEYS":
		if len(cmd.Args) != 1 || cmd.Args[0] != "*" {
			return errors.New("unsupported KEYS pattern (use '*')")
		}
	case "EXPIRE":
		if len(cmd.Args) != 2 {
			return errors.New("wrong number of arguments for 'EXPIRE' command")
		}
		if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
	case "ECHO":
		if len(cmd.Args) != 1 {
			return errors.New("wrong number of arguments for 'ECHO' command")
		}
	case "CONFIG":
		if len(cmd.Args) != 2 || strings.ToUpper(cmd.Args[0]) != "GET" {
			return errors.New("wrong number of arguments for 'CONFIG' command")
		}
	// List commands
	case "LPUSH", "RPUSH":
		if len(cmd.Args) < 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "LPOP", "RPOP", "LLEN":
		if len(cmd.Args) != 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "LRANGE", "LTRIM":
		if len(cmd.Args) != 3 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
		if _, err := strconv.Atoi(cmd.Args[2]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
	case "LINDEX":
		if len(cmd.Args) != 2 {
			return errors.New("wrong number of arguments for 'LINDEX' command")
		}
		if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
	case "LSET":
		if len(cmd.Args) != 3 {
			return errors.New("wrong number of arguments for 'LSET' command")
		}
		if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
	case "LINSERT":
		if len(cmd.Args) != 4 {
			return errors.New("wrong number of arguments for 'LINSERT' command")
		}
		dir := strings.ToUpper(cmd.Args[1])
		if dir != "BEFORE" && dir != "AFTER" {
			return errors.New("syntax error")
		}
	case "LREM":
		if len(cmd.Args) != 3 {
			return errors.New("wrong number of arguments for 'LREM' command")
		}
		if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
	case "LPOS":
		if len(cmd.Args) != 2 {
			return errors.New("wrong number of arguments for 'LPOS' command")
		}
	// Set commands
	case "SADD", "SREM":
		if len(cmd.Args) < 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "SMEMBERS", "SCARD":
		if len(cmd.Args) != 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "SISMEMBER":
		if len(cmd.Args) != 2 {
			return errors.New("wrong number of arguments for 'SISMEMBER' command")
		}
	case "SPOP", "SRANDMEMBER":
		if len(cmd.Args) < 1 || len(cmd.Args) > 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if len(cmd.Args) == 2 {
			if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
				return errors.New("value is not an integer or out of range")
			}
		}
	case "SMOVE":
		if len(cmd.Args) != 3 {
			return errors.New("wrong number of arguments for 'SMOVE' command")
		}
	case "SINTER", "SUNION", "SDIFF":
		if len(cmd.Args) < 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE":
		if len(cmd.Args) < 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "SSCAN":
		if len(cmd.Args) < 2 {
			return errors.New("wrong number of arguments for 'SSCAN' command")
		}
	// ZSet commands
	case "ZADD":
		if len(cmd.Args) != 3 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if _, err := strconv.ParseFloat(cmd.Args[1], 64); err != nil {
			return errors.New("value is not a valid float")
		}
	case "ZREM", "ZSCORE", "ZRANK", "ZREVRANK":
		if len(cmd.Args) != 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "ZCARD":
		if len(cmd.Args) != 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "ZRANGE", "ZREVRANGE":
		if len(cmd.Args) != 3 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if _, err := strconv.Atoi(cmd.Args[1]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
		if _, err := strconv.Atoi(cmd.Args[2]); err != nil {
			return errors.New("value is not an integer or out of range")
		}
	case "ZCOUNT":
		if len(cmd.Args) != 3 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if _, err := strconv.ParseFloat(cmd.Args[1], 64); err != nil {
			return errors.New("min value is not a valid float")
		}
		if _, err := strconv.ParseFloat(cmd.Args[2], 64); err != nil {
			return errors.New("max value is not a valid float")
		}
	// Geo commands
	case "GEOADD":
		if len(cmd.Args) < 4 || (len(cmd.Args)-1)%3 != 0 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		for i := 1; i < len(cmd.Args); i += 3 {
			if _, err := strconv.ParseFloat(cmd.Args[i], 64); err != nil {
				return errors.New("longitude is not a valid float")
			}
			if _, err := strconv.ParseFloat(cmd.Args[i+1], 64); err != nil {
				return errors.New("latitude is not a valid float")
			}
		}
	case "GEODIST":
		if len(cmd.Args) != 3 && len(cmd.Args) != 4 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if len(cmd.Args) == 4 {
			unit := strings.ToLower(cmd.Args[3])
			if unit != "m" && unit != "km" && unit != "mi" && unit != "ft" {
				return errors.New("unsupported unit provided. please use m, km, ft, mi")
			}
		}
	case "GEOPOS", "GEOHASH":
		if len(cmd.Args) < 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	// Deque commands
	case "DQPUSHFRONT", "DQPUSHBACK":
		if len(cmd.Args) < 2 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	case "DQPOPFRONT", "DQPOPBACK", "DQLEN":
		if len(cmd.Args) != 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	// PQ commands
	case "PQPUSH":
		if len(cmd.Args) != 3 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
		if _, err := strconv.ParseFloat(cmd.Args[1], 64); err != nil {
			return errors.New("priority is not a valid float")
		}
	case "PQPOP", "PQLEN":
		if len(cmd.Args) != 1 {
			return fmt.Errorf("wrong number of arguments for '%s' command", cmd.Name)
		}
	}
	return nil
}

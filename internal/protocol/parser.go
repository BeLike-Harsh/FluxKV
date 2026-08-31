package protocol

import (
	"bufio"
	"errors"
	"io"
	"strconv"
	"strings"
)

var (
	ErrInvalidRESP = errors.New("invalid RESP format")
)

// Command represents a parsed command from the client
type Command struct {
	Name string
	Args []string
}

// ParseCommand reads a command from the reader.
// It supports both RESP Arrays of Bulk Strings (like redis-cli) and simple inline commands.
func ParseCommand(r *bufio.Reader) (*Command, error) {
	// Peek the first byte to determine if it's RESP or Inline
	b, err := r.Peek(1)
	if err != nil {
		return nil, err
	}

	if b[0] == '*' {
		return parseRESPArray(r)
	}
	return parseInline(r)
}

func parseInline(r *bufio.Reader) (*Command, error) {
	line, err := r.ReadString('\n')
	if err != nil && err != io.EOF {
		return nil, err
	}

	line = strings.TrimSpace(line)
	if line == "" {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, errors.New("empty command")
	}

	parts := strings.Fields(line)
	if len(parts) == 0 {
		return nil, errors.New("empty command")
	}

	return &Command{
		Name: strings.ToUpper(parts[0]),
		Args: parts[1:],
	}, nil
}

func parseRESPArray(r *bufio.Reader) (*Command, error) {
	// Read "*<number>\r\n"
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}

	if len(line) == 0 || line[0] != '*' {
		return nil, ErrInvalidRESP
	}

	numElements, err := strconv.Atoi(string(line[1:]))
	if err != nil || numElements <= 0 {
		return nil, ErrInvalidRESP
	}

	var parts []string
	for i := 0; i < numElements; i++ {
		// Read "$<length>\r\n"
		bLine, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(bLine) == 0 || bLine[0] != '$' {
			return nil, ErrInvalidRESP
		}

		length, err := strconv.Atoi(string(bLine[1:]))
		if err != nil || length < -1 {
			return nil, ErrInvalidRESP
		}

		if length == -1 {
			parts = append(parts, "") // Null bulk string
			continue
		}

		// Read the actual string data
		buf := make([]byte, length)
		_, err = io.ReadFull(r, buf)
		if err != nil {
			return nil, err
		}

		// Read the trailing \r\n
		crlf := make([]byte, 2)
		_, err = io.ReadFull(r, crlf)
		if err != nil || crlf[0] != '\r' || crlf[1] != '\n' {
			return nil, ErrInvalidRESP
		}

		parts = append(parts, string(buf))
	}

	if len(parts) == 0 {
		return nil, ErrInvalidRESP
	}

	return &Command{
		Name: strings.ToUpper(parts[0]),
		Args: parts[1:],
	}, nil
}

// readLine reads until \n and strips \r\n
func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) >= 2 && line[len(line)-2] == '\r' {
		return line[:len(line)-2], nil
	}
	return line[:len(line)-1], nil
}

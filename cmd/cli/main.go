package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
)

func main() {
	host := flag.String("host", "127.0.0.1", "Server host")
	port := flag.Int("port", 6379, "Server port")
	flag.Parse()

	address := fmt.Sprintf("%s:%d", *host, *port)
	conn, err := net.Dial("tcp", address)
	if err != nil {
		fmt.Printf("Could not connect to server at %s: %v\n", address, err)
		os.Exit(1)
	}
	defer conn.Close()

	// One-shot commands (e.g. mydb-cli GET name)
	args := flag.Args()
	if len(args) > 0 {
		err := sendRESPCommand(conn, args)
		if err != nil {
			fmt.Printf("Error sending command: %v\n", err)
			return
		}

		readAndPrintResponse(conn)
		return
	}

	// Interactive mode
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("FluxKV> ")
		input, err := reader.ReadString('\n')
		if err != nil {
			break // Handle EOF (Ctrl+D)
		}

		input = strings.TrimSpace(input)
		if input == "" {
			continue
		}
		
		parts := strings.Fields(input)
		if len(parts) == 0 {
			continue
		}

		lowerInput := strings.ToLower(parts[0])
		if lowerInput == "exit" || lowerInput == "quit" {
			break
		}

		// Send command to server
		err = sendRESPCommand(conn, parts)
		if err != nil {
			fmt.Printf("Error sending command: %v\n", err)
			break
		}

		// Read and display response
		readAndPrintResponse(conn)
	}
}

// sendRESPCommand formats arguments into a RESP Array of Bulk Strings and sends it.
func sendRESPCommand(conn net.Conn, args []string) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, arg := range args {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}
	_, err := conn.Write([]byte(sb.String()))
	return err
}

// readAndPrintResponse reads the raw RESP response from the server and formats it for the CLI.
func readAndPrintResponse(conn net.Conn) {
	// Creating a new reader per response isn't strictly ideal if pipelining, 
	// but it's fine for interactive ping-pong mode.
	reader := bufio.NewReader(conn)
	if err := printRESP(reader, ""); err != nil {
		fmt.Printf("Error reading response: %v\n", err)
	}
}

func printRESP(r *bufio.Reader, prefix string) error {
	b, err := r.ReadByte()
	if err != nil {
		return err
	}
	line, err := r.ReadString('\n')
	if err != nil {
		return err
	}
	line = strings.TrimSpace(line)

	switch b {
	case '+': // Simple String
		fmt.Printf("%s%s\n", prefix, line)
	case '-': // Error
		fmt.Printf("%s(error) %s\n", prefix, line)
	case ':': // Integer
		fmt.Printf("%s(integer) %s\n", prefix, line)
	case '$': // Bulk String
		var size int
		fmt.Sscanf(line, "%d", &size)
		if size == -1 {
			fmt.Printf("%s(nil)\n", prefix)
			return nil
		}
		data := make([]byte, size)
		for total := 0; total < size; {
			n, err := r.Read(data[total:])
			if err != nil {
				return err
			}
			total += n
		}
		r.ReadString('\n') // consume trailing \r\n
		fmt.Printf("%s\"%s\"\n", prefix, string(data))
	case '*': // Array
		var count int
		fmt.Sscanf(line, "%d", &count)
		if count == -1 {
			fmt.Printf("%s(nil)\n", prefix)
			return nil
		}
		if count == 0 {
			fmt.Printf("%s(empty array)\n", prefix)
			return nil
		}
		// For nested elements inside an array, prefix with index. If already inside array, stack prefixes.
		for i := 0; i < count; i++ {
			elemPrefix := fmt.Sprintf("%d) ", i+1)
			if prefix != "" {
				elemPrefix = prefix + elemPrefix
			}
			if err := printRESP(r, elemPrefix); err != nil {
				return err
			}
		}
	default:
		fmt.Printf("Unknown RESP type: %c%s\n", b, line)
	}
	return nil
}

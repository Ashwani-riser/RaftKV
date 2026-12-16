package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/Ashwani-riser/raftkv/internal/storage"
)

func main() {
	var store storage.Store = storage.NewInMemoryStore()

	scanner := bufio.NewScanner(os.Stdin)

	fmt.Println("Welcome to RaftKV!")
	fmt.Println("Type HELP to see available commands.")

	for {
		fmt.Print("RaftKV> ")

		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())

		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		command := strings.ToUpper(parts[0])

		switch command {
		case "PUT":
			if len(parts) < 3 {
				fmt.Println("Usage: PUT <key> <value>")
				continue
			}

			key := parts[1]
			value := strings.Join(parts[2:], " ")

			if err := store.Put(key, value); err != nil {
				fmt.Println("ERROR:", err)
				continue
			}

			fmt.Println("OK")

		case "GET":
			if len(parts) != 2 {
				fmt.Println("Usage: GET <key>")
				continue
			}

			value, err := store.Get(parts[1])
			if err != nil {
				fmt.Println("ERROR:", err)
				continue
			}

			fmt.Println(value)

		case "DELETE":
			if len(parts) != 2 {
				fmt.Println("Usage: DELETE <key>")
				continue
			}

			if err := store.Delete(parts[1]); err != nil {
				fmt.Println("ERROR:", err)
				continue
			}

			fmt.Println("OK")

		case "HELP":
			fmt.Println("Available commands:")
			fmt.Println("PUT <key> <value>")
			fmt.Println("GET <key>")
			fmt.Println("DELETE <key>")
			fmt.Println("HELP")
			fmt.Println("EXIT")

		case "EXIT":
			fmt.Println("Shutting down RaftKV...")
			return

		default:
			fmt.Println("Unknown command. Type HELP.")
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Println("Input error:", err)
	}
}

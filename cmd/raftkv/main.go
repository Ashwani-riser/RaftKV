package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/Ashwani-riser/raftkv/internal/storage"
)

func main() {
	store, err := storage.OpenPersistentStore("data/raftkv.wal")
	if err != nil {
		fmt.Println("Failed to open database:", err)
		return
	}
	defer store.Close()

	scanner := bufio.NewScanner(os.Stdin)

	fmt.Println("Welcome to RaftKV!")
	fmt.Println("Type HELP to see available commands.")

	for {
		fmt.Print("RaftKV> ")

		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())

		if input == "" {
			continue
		}

		parts := strings.Fields(input)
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
			} else {
				fmt.Println("OK")
			}

		case "GET":
			if len(parts) != 2 {
				fmt.Println("Usage: GET <key>")
				continue
			}

			value, err := store.Get(parts[1])
			if err != nil {
				fmt.Println("ERROR:", err)
			} else {
				fmt.Println(value)
			}

		case "DELETE":
			if len(parts) != 2 {
				fmt.Println("Usage: DELETE <key>")
				continue
			}

			if err := store.Delete(parts[1]); err != nil {
				fmt.Println("ERROR:", err)
			} else {
				fmt.Println("OK")
			}

		case "SCAN":
			if len(parts) != 3 {
				fmt.Println("Usage: SCAN <startKey|*> <endKey|*>")
				continue
			}

			startKey := parts[1]
			endKey := parts[2]

			// '*' represents an unbounded range.
			if startKey == "*" {
				startKey = ""
			}

			if endKey == "*" {
				endKey = ""
			}

			entries, err := store.Scan(startKey, endKey)
			if err != nil {
				fmt.Println("ERROR:", err)
				continue
			}

			if len(entries) == 0 {
				fmt.Println("(no entries)")
				continue
			}

			for _, entry := range entries {
				fmt.Printf("%s %s\n", entry.Key, entry.Value)
			}

		case "HELP":
			fmt.Println("Available commands:")
			fmt.Println("PUT <key> <value>")
			fmt.Println("GET <key>")
			fmt.Println("DELETE <key>")
			fmt.Println("SCAN <startKey|*> <endKey|*>")
			fmt.Println("* represents an unbounded range")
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

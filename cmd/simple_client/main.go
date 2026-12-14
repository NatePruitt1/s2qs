package main

import (
	"encoding/json"
	"fmt"
	reworkinternal "ssqs/rework-internal"
)

func main() {
	client := reworkinternal.NewClient("http://localhost:8080", 0)
	for range 100 {
		data := map[string]string{
			"message": "hello",
		}

		jsonBytes, err := json.Marshal(data)
		if err != nil {
			panic(err)
		}

		fmt.Printf("Return: %v\n", client.Push(jsonBytes))
	}

	for range 101 {
		msg, err := client.Pop()
		fmt.Printf("Returns from pop:\nErr: %v\nMsg: %v\n", err, msg)
		if msg != nil {
			err = client.Delete(int(msg.MessageId))
			fmt.Printf("Delete Response: %v\n", err)
		}
	}
}

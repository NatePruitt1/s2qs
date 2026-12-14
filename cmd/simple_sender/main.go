package main

import (
	"encoding/json"
	"fmt"
	reworkinternal "ssqs/rework-internal"
)

func main() {
	client := reworkinternal.NewClient("http://localhost:8080", 0)

	go sendData(client)
	getAndProcess(client)
}

func sendData(client *reworkinternal.Client) {
	msg := map[string]int{
		"a": 0,
		"b": 0,
	}

	for i := range 100 {
		msg["a"] = i
		data, err := json.Marshal(msg)
		if err != nil {
			panic(err)
		}

		client.Push(data)
	}
}

func getAndProcess(client *reworkinternal.Client) {
	for range 100 {
		msg, ok := client.Pop()
		if ok != nil {
			panic("Message not found")
		}

		var data map[string]int
		json.Unmarshal(*msg.Data, &data)

		fmt.Printf("Ans: %d\n", data["a"]+data["b"])
		err := client.Delete(int(msg.MessageId))
		if err != nil {
			panic(err)
		}
	}
}

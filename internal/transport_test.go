package internal

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"maps"
	"net"
	"runtime"
	"testing"
	"time"
)

func BuildBasicTransport(t *testing.T, testCtx context.Context, filename string) (*HTTPTransport, string) {
	t.Helper()

	transport := TransportFromConfigFile(filename)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Error encountered building listener: %v", err)
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		transport.StartWithListener(listener, testCtx)
	}()

	// 2. Trigger shutdown as soon as t.Context() cancels
	go func() {
		<-testCtx.Done()
		_ = transport.Server.Close()
	}()

	// 3. Wait for StartWithListener to completely finish before moving to the next test
	t.Cleanup(func() {
		<-serveDone
	})

	return transport, "http://" + listener.Addr().String()
}

func BuildSampleTransport(t *testing.T, testCtx context.Context) (*HTTPTransport, string) {
	t.Helper()
	return BuildBasicTransport(t, testCtx, "../simple.yaml")
}

func WrapPush(t *testing.T, client *Client, data json.RawMessage) {
	t.Helper()

	err := client.Push(data)
	if err != nil {
		t.Fatalf("Error pushing message: %v", err)
	}
}

func WrapPop(t *testing.T, client *Client) *Message {
	t.Helper()

	msg, err := client.Pop()
	if err != nil {
		t.Fatalf("Error popping message: %v", err)
	}
	return msg
}

func TestPushMessage(t *testing.T) {
	_, addr := BuildSampleTransport(t, t.Context())

	client := NewClient(addr, 0)
	message := map[string]string{
		"Message": "Hello",
	}

	dat, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("Error marshalling test message: %v", err)
	}

	WrapPush(t, client, dat)

	msg := WrapPop(t, client)

	var rcvdData map[string]string

	err = json.Unmarshal(*msg.Data, &rcvdData)

	if !maps.Equal(rcvdData, message) {
		t.Fatalf("Returned Messages do not match: %v, %v", rcvdData, message)
	}
}

func TestDeleteMessage(t *testing.T) {
	_, addr := BuildSampleTransport(t, t.Context())

	client := NewClient(addr, 0)
	message := map[string]string{
		"Message": "Hello",
	}

	dat, _ := json.Marshal(message)
	WrapPush(t, client, dat)
	msg := WrapPop(t, client)

	err := client.Delete(msg)
	if err != nil {
		t.Fatalf("Error deleting with valid message handler: %v", err)
	}
}

func TestDeleteMessageWrongHandler(t *testing.T) {
	_, addr := BuildSampleTransport(t, t.Context())
	client := NewClient(addr, 0)
	message := map[string]string{
		"Message": "Hello",
	}

	dat, _ := json.Marshal(message)
	WrapPush(t, client, dat)
	msg := WrapPop(t, client)
	msg.DeleteHandle[0] += 1
	err := client.Delete(msg)
	if err == nil {
		t.Fatalf("Error not encountered with invalid message delete handle.")
	}
}

func TestDeleteMessageWithExpiredHandle(t *testing.T) {
	transport, addr := BuildSampleTransport(t, t.Context())

	client := NewClient(addr, 0)
	message := map[string]string{
		"Message": "Hello",
	}

	dat, _ := json.Marshal(message)
	WrapPush(t, client, dat)
	msg := WrapPop(t, client)

	time.Sleep(transport.Queues[0].Config.VisibilityTimeout + (1 * time.Second))

	err := client.Delete(msg)
	if err == nil {
		t.Fatalf("No error when deleting with invalid delete handle.")
	}
}

func TestRepeatedDeleteMessage(t *testing.T) {
	_, addr := BuildSampleTransport(t, t.Context())

	client := NewClient(addr, 0)
	message := map[string]string{
		"Message": "Hello",
	}

	dat, _ := json.Marshal(message)
	WrapPush(t, client, dat)
	msg := WrapPop(t, client)

	err := client.Delete(msg)
	if err != nil {
		t.Fatalf("Error deleting with valid message handler: %v", err)
	}

	err = client.Delete(msg)
	if err == nil {
		t.Fatalf("No error on repeated delete.")
	}
}

func TestSoakMessage(t *testing.T) {
	duration := 15 * time.Minute
	origOutput := log.Writer()
	log.SetOutput(io.Discard)
	t.Cleanup(func() {
		log.SetOutput(origOutput)
	})

	_, addr := BuildSampleTransport(t, t.Context())
	client := NewClient(addr, 0)

	runtime.GC()
	startRoutines := runtime.NumGoroutine()

	deadline := time.Now().Add(duration)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	count := 0

	for time.Now().Before(deadline) {
		select {
		case <-ticker.C:
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			t.Logf("goroutines=%d heap_alloc_mb=%d", runtime.NumGoroutine(), m.HeapAlloc/1024/1024)
		default:
			message := map[string]int{
				"Id": count,
			}
			dat, _ := json.Marshal(message)
			WrapPush(t, client, dat)
			msg := WrapPop(t, client)

			var rcvdData map[string]int

			err := json.Unmarshal(*msg.Data, &rcvdData)

			if !maps.Equal(rcvdData, message) {
				t.Fatalf("Returned Messages do not match: %v, %v", rcvdData, message)
			}

			err = client.Delete(msg)
			if err != nil {
				t.Fatalf("Error deleting with valid message handler: %v", err)
			}

			count += 1
		}
	}

	time.Sleep(2 * time.Second)
	runtime.GC()

	endRoutines := runtime.NumGoroutine()
	t.Logf("Messages sent: %d. Throughput (mps): %f", count, float64(count)/duration.Seconds())

	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	t.Logf("FINAL: goroutines=%d heap_alloc_mb=%d", runtime.NumGoroutine(), m.HeapAlloc/1024/1024)

	if endRoutines > startRoutines+5 {
		t.Fatalf("goroutine leak detected: start %d, after: %d", startRoutines, endRoutines)
	}
}

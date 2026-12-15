package internal

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"
)

// A transport's lifecycle works as a translator between an underlying queue core setup
// and a way to transport that data between the core and a client.

type HTTPTransport struct {
	Queues map[int]*QueueCore
	Listen string
	Server *http.Server
}

var ErrNoSuchQueue = errors.New("no queue with id exists.")

func (ht *HTTPTransport) GetRedrive() ReDriveFunc {
	return func(targetQueueId int, msg Message) error {
		q, ok := ht.Queues[targetQueueId]
		if !ok {
			return ErrNoSuchQueue
		}

		newMessage := q.AcquireMessage(msg.Data)

		err := q.PushMessage(newMessage)
		return err
	}
}

func (ht *HTTPTransport) PopMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			log.Printf("Queue %s Pop: ID path could not be converted to number.\n", r.PathValue("id"))
			return
		}

		queue, ok := ht.Queues[id]
		if !ok || queue == nil {
			http.Error(w, ErrNoSuchQueue.Error(), http.StatusNotFound)
			log.Printf("Queue %d Pop: Queue not found.", id)
			return
		}

		msg, ok := queue.PollMessage()
		if !ok {
			http.Error(w, "No message to pull.", http.StatusNotFound)
			log.Printf("Queue %d Pop: No message to pop.", id)
			return
		}

		b, _ := json.Marshal(msg)
		w.WriteHeader(http.StatusAccepted)
		w.Write(b)
		w.Header().Add("Content-Type", "application/json")

		log.Printf("Queue %d Pop: Pop successful. Sending Message: %v\n", id, msg)
	})
}

func (ht *HTTPTransport) PushMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			log.Printf("Queue %s Push: ID path could not be converted to number.\n", r.PathValue("id"))
			return
		}

		queue, ok := ht.Queues[id]
		if !ok || queue == nil {
			http.Error(w, ErrNoSuchQueue.Error(), http.StatusNotFound)
			log.Printf("Queue %d Push: Queue not found.", id)
			return
		}

		var raw json.RawMessage
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&raw); err != nil {
			http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
			log.Printf("Queue %d Push: Invalid JSON %v\n", id, r.Body)
			return
		}

		if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			http.Error(w, "Request body must contain a single JSON value", http.StatusBadRequest)
			log.Printf("Queue %d Push: Double JSON data found: %v.\nJSON already found: %v\n", r.Body, raw, err)
			return
		}

		msg := queue.AcquireMessage(&raw)
		err = queue.PushMessage(msg)
		if err != nil {
			http.Error(w, "Error pushing message", http.StatusInternalServerError)
			log.Printf("Queue %d Push: Could not push message: %v\n", id, msg)
			return
		}

		w.WriteHeader(http.StatusAccepted)
		log.Printf("Queue %d Push: Completed Push.", id)
	})
}

func (ht *HTTPTransport) DeleteMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			log.Printf("Queue %s Delete UNK: Failed to parse ID path value.", r.PathValue("id"))
			return
		}

		mid, err := strconv.Atoi(r.PathValue("mid"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			log.Printf("Queue %d Delete %s: Failed to parse message ID path value (/{mid}). Error: %v", id, r.PathValue("mid"), err)
			return
		}

		handle := r.Header.Get("X-Delete-Handle")
		if handle == "" {
			http.Error(w, ErrDeleteHandleInvalid.Error(), http.StatusUnauthorized)
			log.Printf("Queue %d Delete %d: Empty X-Delete-Handle header.", id, mid)
			return
		}

		var finalHandle DeleteHandle
		if err = finalHandle.UnmarshalText([]byte(handle)); err != nil {
			http.Error(w, ErrDeleteHandleInvalid.Error(), http.StatusUnauthorized)
			log.Printf("Queue %d Delete %d: X-Delete-Handler header failed to parse. Header: %s", id, mid, handle)
			return
		}

		queue, ok := ht.Queues[id]
		if !ok || queue == nil {
			http.Error(w, ErrNoSuchQueue.Error(), http.StatusNotFound)
			log.Printf("Queue %d Delete %d: Failed to find queue with ID.", id, mid)
			return
		}

		err = queue.DeleteMessage(uint64(mid), finalHandle)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			log.Printf("Queue %d Delete %d: Failed to delete message. Error: %v", id, mid, err)
			return
		}

		w.WriteHeader(http.StatusNoContent)
		log.Printf("Queue %d Delete %d: Delete Successful.", id, mid)
	})
}

func (ht *HTTPTransport) GetMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not implemented", http.StatusInternalServerError)
	})
}

func (httpTransport *HTTPTransport) StartWithListener(ln net.Listener, ctx context.Context) {
	// Start the Reaper thread

	ticker := time.NewTicker(250 * time.Millisecond)
	for _, v := range httpTransport.Queues {
		go func() {
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					v.Reap()
				}
			}
		}()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /pop/{id}", httpTransport.PopMessageHandler().ServeHTTP)
	mux.HandleFunc("POST /push/{id}", httpTransport.PushMessageHandler().ServeHTTP)
	mux.HandleFunc("DELETE /del/{id}/{mid}", httpTransport.DeleteMessageHandler().ServeHTTP)
	mux.HandleFunc("GET /get/{id}/{mid}", httpTransport.GetMessageHandler().ServeHTTP)

	server := &http.Server{
		Handler: mux,
		BaseContext: func(_ net.Listener) context.Context {
			return ctx
		},
	}

	httpTransport.Server = server

	err := server.Serve(ln)
	if err != nil {
		ctx.Done()
	}
}

func (httpTransport *HTTPTransport) Start(ctx context.Context) {
	listener, err := net.Listen("tcp", httpTransport.Listen)
	if err != nil {
		ctx.Done()
		panic(err)
	}

	httpTransport.StartWithListener(listener, ctx)
}

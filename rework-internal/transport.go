package reworkinternal

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
			return
		}

		queue, ok := ht.Queues[id]
		if !ok || queue == nil {
			http.Error(w, ErrNoSuchQueue.Error(), http.StatusNotFound)
			return
		}

		msg, ok := queue.PopMessage()
		if !ok {
			http.Error(w, "No message to pull.", http.StatusNotFound)
			return
		}

		b, _ := json.Marshal(msg)
		w.Write(b)
		w.Header().Add("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		return
	})
}

func (ht *HTTPTransport) PushMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		queue, ok := ht.Queues[id]
		if !ok || queue == nil {
			http.Error(w, ErrNoSuchQueue.Error(), http.StatusNotFound)
			return
		}

		var raw json.RawMessage
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&raw); err != nil {
			http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
			return
		}

		if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			http.Error(w, "Request body must contain a single JSON value", http.StatusBadRequest)
			return
		}

		msg := queue.AcquireMessage(&raw)
		err = queue.PushMessage(msg)
		if err != nil {
			http.Error(w, "Error pushing message", http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusAccepted)
	})
}

func (ht *HTTPTransport) DeleteMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		mid, err := strconv.Atoi(r.PathValue("mid"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		queue, ok := ht.Queues[id]
		if !ok || queue == nil {
			http.Error(w, ErrNoSuchQueue.Error(), http.StatusNotFound)
			return
		}

		err = queue.DeleteMessage(uint64(mid))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusAccepted)
		return
	})
}

func (ht *HTTPTransport) GetMessageHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not implemented", http.StatusInternalServerError)
	})
}

func (httpTransport *HTTPTransport) Start() {
	// Start the Reaper thread.
	rootCtx := context.Background()

	ticker := time.NewTicker(250 * time.Millisecond)
	for _, v := range httpTransport.Queues {
		go func() {
			defer ticker.Stop()

			for {
				select {
				case <-rootCtx.Done():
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
		Addr:    httpTransport.Listen,
		Handler: mux,
		BaseContext: func(_ net.Listener) context.Context {
			return rootCtx
		},
	}

	err := http.ListenAndServe(server.Addr, server.Handler)
	if err != nil {
		rootCtx.Done()
		panic(err)
	}
}

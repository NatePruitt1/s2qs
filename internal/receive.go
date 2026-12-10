package internal

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
)

func MessageHandlerProvider(sq *SimpleQueue) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.Printf("Pushing a message.")
		if r.ContentLength > int64(sq.config.MaxSize) {
			http.Error(w, "Payload too large", http.StatusRequestEntityTooLarge)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, int64(sq.config.MaxSize))
		defer r.Body.Close()

		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			// Check specifically if the limit was exceeded
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				http.Error(w, "Payload too large", http.StatusRequestEntityTooLarge) // 413
				return
			}

			// Handle other read errors (e.g., client disconnected mid-stream)
			http.Error(w, "Bad request", http.StatusBadRequest) // 400
			return
		}

		sq.QueueLock.Lock()
		sq.PushData(bodyBytes)
		sq.QueueLock.Unlock()
		w.WriteHeader(http.StatusAccepted)
	})
}

func MessageRequestProvider(sq *SimpleQueue) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		sq.QueueLock.Lock()
		defer sq.QueueLock.Unlock()
		message, ok := sq.Pop()
		if ok {
			if err := json.NewEncoder(w).Encode(message); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		} else {
			http.Error(w, "No messages to retrieve", http.StatusRequestedRangeNotSatisfiable)
			return
		}

		w.WriteHeader(http.StatusOK)
		w.Header().Set("Content-Type", "application/json")
	})
}

type AckPayload struct {
	SeqID [16]byte `json:"message_id"`
}

func MessageAckProvider(sq *SimpleQueue) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, int64(sq.config.MaxSize))
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()

		var payload AckPayload
		err := dec.Decode(&payload)
		if err != nil {
			http.Error(w, "Invalid Ack Payload.", http.StatusBadRequest)
			return
		}

		err = dec.Decode(&struct{}{})
		if !errors.Is(err, io.EOF) {
			http.Error(w, "Request body must have only 1 json object.", http.StatusBadRequest)
			return
		}

		sq.QueueLock.Lock()
		defer sq.QueueLock.Unlock()
		err = sq.Ack(uint128BE(payload.SeqID))
		if err == ErrMessageNotFound {
			http.Error(w, "Message not found to acknowledge.", http.StatusNotFound)
			return
		}

		w.WriteHeader(http.StatusAccepted)
	})
}

package main

import (
	"log"
	"net/http"
	"ssqs/internal"
	"time"
)

func main() {
	sqsc := internal.SimpleQueueConfig{
		VisibilityTimeout: 30 * time.Second,
		MessageDelay:      0 * time.Second,
		RetainTime:        12 * time.Hour,
		PollTime:          20 * time.Second,
		MaxSize:           1024,
		DLQRetries:        3,
	}

	sqs := internal.NewSQS(sqsc)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /", internal.MessageHandlerProvider(sqs))
	mux.HandleFunc("GET /", internal.MessageRequestProvider(sqs))
	mux.HandleFunc("POST /ack", internal.MessageAckProvider(sqs))

	srv := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	log.Printf("Listening on http://localhost%s", srv.Addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Server failed: %v", err)
	}
}

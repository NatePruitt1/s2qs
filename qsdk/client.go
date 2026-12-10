package qsdk

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"ssqs/internal"
	"time"
)

var ErrMessagePushFailed = errors.New("message failed to push.")
var ErrNoMessageAvailable = errors.New("no message to poll.")

type QueueClient struct {
	Addr        string
	MaxBodySize int
	client      *http.Client
}

func NewQueueClient(serverAddr string, maxbodysize int) *QueueClient {
	return &QueueClient{
		Addr:        serverAddr,
		MaxBodySize: maxbodysize,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (qc *QueueClient) PushData(data []byte) error {
	req, _ := http.NewRequest(http.MethodPost, qc.Addr, bytes.NewBuffer(data))
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := qc.client.Do(req)
	if err != nil {
		return err
	}

	if resp.StatusCode != 202 {
		return fmt.Errorf("server code %d: %w", resp.StatusCode, ErrMessagePushFailed)
	} else {
		return nil
	}
}

func (qc *QueueClient) PollData() (internal.Message, error) {
	req, _ := http.NewRequest(http.MethodGet, qc.Addr, nil)
	resp, err := qc.client.Do(req)
	if err != nil {
		return internal.Message{}, err
	}

	if resp.StatusCode != 200 {
		return internal.Message{}, fmt.Errorf("failed to retrieve with error code %d: %w", resp.StatusCode, ErrNoMessageAvailable)
	}
	var msg internal.Message
	if err = json.NewDecoder(resp.Body).Decode(&msg); err != nil {
		return internal.Message{}, fmt.Errorf("failed to decode json: %w", err)
	}

	return msg, nil
}

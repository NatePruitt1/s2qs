package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"
)

type Client struct {
	Addr       string
	QueueId    int
	WorkClient *http.Client
}

func NewClient(addr string, queueid int) *Client {
	return &Client{
		Addr:    addr,
		QueueId: queueid,
		WorkClient: &http.Client{
			Timeout: 120 * time.Second,
		},
	}
}

func (c *Client) Push(data json.RawMessage) error {
	req, err := http.NewRequest("POST", c.Addr+"/push/"+strconv.Itoa(c.QueueId), bytes.NewBuffer(data))
	if err != nil {
		return err
	}

	resp, err := c.WorkClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return errors.New("failed to push data.")
	}

	return nil
}

func (c *Client) Pop() (*Message, error) {
	req, err := http.NewRequest("GET", c.Addr+"/pop/"+strconv.Itoa(c.QueueId), nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.WorkClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 300 {
		var msg Message
		err = json.NewDecoder(resp.Body).Decode(&msg)
		if err != nil {
			return nil, err
		}

		return &msg, err
	} else {
		return nil, errors.New("no messages to pop.")
	}
}

func (c *Client) Delete(msg *Message) error {
	req, err := http.NewRequest("DELETE", c.Addr+"/del/"+strconv.Itoa(c.QueueId)+"/"+strconv.Itoa(int(msg.MessageId)), nil)
	if err != nil {
		return err
	}

	marshalledHandle, err := msg.DeleteHandle.MarshalText()
	if err != nil {
		return err
	}

	req.Header.Set("X-Delete-Handle", string(marshalledHandle))

	resp, err := c.WorkClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return errors.New("message could not be deleted.")
	} else {
		return nil
	}
}

package reworkinternal

import (
	"encoding/json"
	"time"
)

type MessageState string

const (
	READY   MessageState = "READY"
	DELAYED MessageState = "DELAY"
	HIDDEN  MessageState = "HIDDEN"
)

type Message struct {
	Deleted    bool
	Data       json.RawMessage
	State      MessageState
	ReadyTime  time.Time
	DeleteTime time.Time
	MessageId  uint64
	SendCount  uint64
}

func NewMessage(id uint64, data json.RawMessage, state MessageState, cfg QueueConfig) *Message {
	readyTime := time.Now()

	switch state {
	case DELAYED:
		readyTime = readyTime.Add(cfg.MessageDelay)
	case HIDDEN:
		readyTime = readyTime.Add(cfg.VisibilityTimeout)
	}

	return &Message{
		Deleted:    false,
		Data:       data,
		State:      state,
		ReadyTime:  readyTime,
		DeleteTime: time.Now().Add(cfg.RetainTime),
		MessageId:  id,
		SendCount:  0,
	}
}

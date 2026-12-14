package internal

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
	Deleted      bool             `json:"deleted"`
	Data         *json.RawMessage `json:"data"`
	State        MessageState     `json:"-"`
	CreationTime time.Time        `json:"creation"`
	ReadyTime    time.Time        `json:"-"`
	ExpireTime   time.Time        `json:"expire"`
	MessageId    uint64           `json:"id"`
	SendCount    uint64           `json:"sent_count"`
	DeleteHandle DeleteHandle     `json:"delete_handle"`
}

func NewMessage(id uint64, data *json.RawMessage, state MessageState, cfg QueueConfig) *Message {
	startTime := time.Now()

	return &Message{
		Deleted:      false,
		Data:         data,
		State:        state,
		CreationTime: startTime,
		ReadyTime:    startTime,
		ExpireTime:   startTime.Add(cfg.RetainTime),
		MessageId:    id,
		SendCount:    0,
	}
}

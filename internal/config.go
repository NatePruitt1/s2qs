package internal

import (
	"sync"
	"time"
)

type QueueConfig struct {
	VisibilityTimeout time.Duration
	RetainTime        time.Duration
	MessageDelay      time.Duration
	PollTime          time.Duration
	MaxSize           int
	DLQRetries        int
	DLQConfig         int
	UseDLQ            bool
}

func (cfg *QueueConfig) ToQueue(transport *HTTPTransport) *QueueCore {
	var redriveFunc ReDriveFunc = transport.GetRedrive()
	if !cfg.UseDLQ {
		redriveFunc = func(targetQueueId int, msg Message) error { return nil }
	}
	return &QueueCore{
		Messages:        make(map[uint64]*Message),
		ReadyMessages:   make([]*Message, 0, 1024), // approx 2mb ring buffer, assuming each pointer is an 8 byte address (different on non 64bit arch)
		DelayedMessages: NewReadyTimeHeap(1024),
		HiddenMessages:  NewReadyTimeHeap(1024),
		ExpireList:      NewExpireTimeHeap(1024),
		Salt:            "not implemented",
		Config:          *cfg,
		Lock:            sync.RWMutex{},
		readySignal:     make(chan struct{}, 1),
		DLQId:           cfg.DLQConfig,
		DLQFunc:         redriveFunc,
		ParentTransport: transport,
	}
}

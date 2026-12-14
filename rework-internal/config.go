package reworkinternal

import (
	"sync"
	"time"

	"github.com/hedzr/go-ringbuf/v2/mpmc"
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
	if cfg.UseDLQ {
		redriveFunc = func(targetQueueId int, msg Message) error { return nil }
	}
	return &QueueCore{
		Messages:         make(map[uint64]*Message),
		ReadyMessages:    mpmc.New[*Message](0x40000), // approx 2mb ring buffer, assuming each pointer is an 8 byte address (different on non 64bit arch)
		DelayedMessages:  make(MessageHeap, 0, 1024),
		HiddenMessages:   make(MessageHeap, 0, 1024),
		ExpireList:       make(MessageHeap, 0, 1024),
		Salt:             "not implemented",
		Config:           *cfg,
		Lock:             sync.RWMutex{},
		ReadyMessageSema: make(chan int, 1024),
		DLQId:            cfg.DLQConfig,
		DLQFunc:          redriveFunc,
		ParentTransport:  transport,
	}
}

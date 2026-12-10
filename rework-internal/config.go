package reworkinternal

import "time"

type QueueConfig struct {
	VisibilityTimeout time.Duration
	RetainTime        time.Duration
	MessageDelay      time.Duration
	PollTime          time.Duration
	MaxSize           int
	DLQRetries        int
}

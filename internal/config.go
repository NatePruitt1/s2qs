package internal

import "time"

type SimpleQueueConfig struct {
	VisibilityTimeout time.Duration
	RetainTime        time.Duration
	MessageDelay      time.Duration
	PollTime          time.Duration
	MaxSize           int
	DLQRetries        int
}

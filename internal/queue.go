package internal

import (
	"container/heap"
	"errors"
	"log"
	"slices"
	"sync"
	"time"
)

type SimpleQueue struct {
	HighestSeq      uint128BE
	DelayedMessages []Message
	ReadyMessages   MessageHeap
	HiddenMessages  []Message
	DLQ             []Message
	config          SimpleQueueConfig
	QueueLock       sync.Mutex
}

func NewSQS(cfg SimpleQueueConfig) *SimpleQueue {
	return &SimpleQueue{
		DelayedMessages: make([]Message, 0),
		ReadyMessages:   make(MessageHeap, 0),
		HiddenMessages:  make([]Message, 0),
		DLQ:             make([]Message, 0),
		config:          cfg,
		QueueLock:       sync.Mutex{},
	}
}

func (sq *SimpleQueue) checkLock() {
	if sq.QueueLock.TryLock() {
		sq.QueueLock.Unlock()
		panic("Attempted lock-required operation without lock.")
	}
}

var ErrMessageNotFound = errors.New("message not found.")

// Push Message
// Pushes a message onto the ready heap.
func (sq *SimpleQueue) Push(msg Message) {
	sq.checkLock()
	sq.ReadyMessages.PushMsg(msg)
}

// Pop Messages
// Pops a message from the ready heap.
func (sq *SimpleQueue) Pop() (Message, bool) {
	sq.checkLock()
	msg, ok := sq.ReadyMessages.PopMsg()

	msg.HiddenStartTimestamp = time.Now()
	sq.HiddenMessages = append(sq.HiddenMessages, msg)

	return msg, ok
}

// Hide Message By SeqId
// Hides a message in the ready queue by its sequence ID.
func (sq *SimpleQueue) Hide(seqId uint128BE) error {
	sq.checkLock()

	// Search through ready messages for the seqId
	msg, err := sq.getFromReady(seqId)
	if err != nil {
		return err
	} else {
		msg.HiddenStartTimestamp = time.Now()
		msg.Retries += 1

		sq.HiddenMessages = append(sq.HiddenMessages, msg)
	}

	return nil
}

// Acknowledge SeqId
// Acknowledges a message by its sequence ID. Will remove messages from both ready and hidden lists.
func (sq *SimpleQueue) Ack(seqId uint128BE) error {
	sq.checkLock()

	// Attempt to find and remove from the ready queue
	_, err := sq.getFromReady(seqId)
	if err != nil {
		// Try to find in hidden
		_, err = sq.getFromHidden(seqId)
		if err != nil {
			return ErrMessageNotFound
		}
	}

	return nil
}

// Get From Hidden
// Finds message in the hidden list by its seqid. Removes from the list.
func (sq *SimpleQueue) getFromHidden(seqId uint128BE) (Message, error) {
	msgs := make([]Message, 0)
	sq.HiddenMessages = slices.DeleteFunc(sq.HiddenMessages, func(e Message) bool {
		log.Printf("Inner seq id: %v", e.SeqID)
		if e.SeqID == seqId {
			msgs = append(msgs, e)
			return true
		}
		return false
	})

	if len(msgs) == 0 {
		return Message{}, ErrMessageNotFound
	} else {
		return msgs[0], nil
	}
}

// Get From Ready
// Finds message in the ready heap by its seqid. Removes it from the heap.
func (sq *SimpleQueue) getFromReady(seqId uint128BE) (Message, error) {
	// Search through ready messages for the seqId
	ind := -1
	for i := range sq.ReadyMessages {
		if sq.ReadyMessages[i].SeqID == seqId {
			ind = i
		}
	}

	if ind != -1 {
		msg := heap.Remove(&sq.ReadyMessages, ind).(Message)
		return msg, nil
	}

	return Message{}, ErrMessageNotFound
}

// Get Seq
// Gets the next available sequence number
func (sq *SimpleQueue) GetSeq() uint128BE {
	sq.checkLock()
	sq.HighestSeq.AddOne()
	return sq.HighestSeq
}

// Push Data
// Makes a message from data bytes and then puts it into ready queue.
func (sq *SimpleQueue) PushData(messageData []byte) {
	// If there is a delay time, append the message to the hidden queue
	sq.checkLock()

	now := time.Now()

	msg := NewMessage(sq.GetSeq(), messageData, now, now)

	if sq.config.MessageDelay == 0 {
		sq.ReadyMessages.PushMsg(msg)
	} else {
		sq.HiddenMessages = append(sq.HiddenMessages, msg)
	}
}

// Manage Messages
// Moves messages in the hidden and delayed list to ready when their timer expires.
func (sq *SimpleQueue) ManageMessages() {
	sq.QueueLock.Lock()
	defer sq.QueueLock.Unlock()

	// Go through delayed messages to see how many to move to the ready FIFO
	now := time.Now()
	n := 0
	for _, item := range sq.DelayedMessages {
		if now.After(item.HiddenStartTimestamp.Add(sq.config.MessageDelay)) {
			sq.ReadyMessages.PushMsg(item)
		} else {
			sq.DelayedMessages[n] = item
			n += 1
		}
	}
	clear(sq.DelayedMessages[n:])
	sq.DelayedMessages = sq.DelayedMessages[:n]

	// Move all hidden messages into the ready queue that are ready
	n = 0
	for _, item := range sq.HiddenMessages {
		if item.Retries < sq.config.DLQRetries {
			if now.After(item.HiddenStartTimestamp.Add(sq.config.VisibilityTimeout)) {
				if !now.After(item.ExpireStartTimestamp.Add(sq.config.RetainTime)) {
					sq.ReadyMessages.PushMsg(item)
				}
			} else {
				sq.HiddenMessages[n] = item
				n += 1
			}
		} else {
			sq.DLQ = append(sq.DLQ, item)
		}
	}
	clear(sq.HiddenMessages[n:])
	sq.DelayedMessages = sq.HiddenMessages[:n]

	// Delete all messages past the retention time.
	n = 0
	sq.ReadyMessages = slices.DeleteFunc(sq.ReadyMessages, func(e Message) bool {
		return now.After(e.ExpireStartTimestamp.Add(sq.config.RetainTime))
	})

	heap.Init(&sq.ReadyMessages)
}

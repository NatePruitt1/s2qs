package reworkinternal

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hedzr/go-ringbuf/v2/mpmc"
)

type ReDriveFunc func(targetQueueId int, msg Message) error

type QueueCore struct {
	Messages         map[uint64]*Message
	ReadyMessages    mpmc.RingBuffer[*Message]
	DelayedMessages  MessageHeap
	HiddenMessages   MessageHeap
	ExpireList       MessageHeap
	CurrId           atomic.Uint64
	Salt             string
	Config           QueueConfig
	Lock             sync.RWMutex
	ReadyMessageSema chan int

	DLQFunc         ReDriveFunc
	DLQId           int
	ParentTransport *HTTPTransport
}

var ErrNoSuchMessage = errors.New("message not found.")
var ErrIdInUse = errors.New("message id already in use.")

func (qc *QueueCore) getId() uint64 {
	return qc.CurrId.Add(1)
}

func (qc *QueueCore) AcquireMessage(data *json.RawMessage) *Message {
	return NewMessage(qc.getId(), data, READY, qc.Config)
}

func (qc *QueueCore) PushMessage(msg *Message) error {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	state := READY
	if qc.Config.MessageDelay != 0 {
		state = DELAYED
		msg.ReadyTime = time.Now().Add(qc.Config.MessageDelay)
	}

	if _, ok := qc.Messages[msg.MessageId]; ok {
		return ErrIdInUse
	}

	qc.Messages[msg.MessageId] = msg

	qc.ExpireList.PushMsg(msg)

	if state == READY {
		qc.ReadyMessages.Enqueue(msg)
		qc.ReadyMessageSema <- 1
	} else {
		qc.DelayedMessages.PushMsg(msg)
	}

	return nil
}

// Returns a safe copy of the message that we got, so race conditions do not show up.
func (qc *QueueCore) PopMessage() (Message, bool) {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	for !qc.ReadyMessages.IsEmpty() {
		msg, err := qc.ReadyMessages.Dequeue()
		if err != nil {
			return Message{}, false
		}

		if _, ok := qc.Messages[msg.MessageId]; ok && msg.Deleted == false {
			qc.Messages[msg.MessageId].State = DELAYED
			qc.Messages[msg.MessageId].ReadyTime = time.Now().Add(qc.Config.VisibilityTimeout)
			qc.HiddenMessages.PushMsg(msg)
			msg.SendCount += 1
			return *msg, true
		}
	}

	return Message{}, false
}

func (qc *QueueCore) DeleteMessage(id uint64) error {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	if _, ok := qc.Messages[id]; ok {
		qc.Messages[id].Deleted = true
		return nil
	}

	return fmt.Errorf("Message %d was not found for deletion: %w", id, ErrNoSuchMessage)
}

func (qc *QueueCore) PollMessage() (Message, bool) {
	timer := time.NewTimer(qc.Config.PollTime)
	defer timer.Stop()

	select {
	case _, ok := <-qc.ReadyMessageSema:
		if ok {
			return qc.PopMessage()
		} else {
			return Message{}, false
		}
	case <-timer.C:
		return Message{}, false
	}
}

package internal

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type ReDriveFunc func(targetQueueId int, msg Message) error

type QueueCore struct {
	Messages        map[uint64]*Message
	ReadyMessages   []*Message
	DelayedMessages MessageHeap
	HiddenMessages  MessageHeap
	ExpireList      MessageHeap
	CurrId          atomic.Uint64
	Salt            string

	Config      QueueConfig
	Lock        sync.RWMutex
	readySignal chan struct{}

	DLQFunc         ReDriveFunc
	DLQId           int
	ParentTransport *HTTPTransport
}

var ErrNoSuchMessage = errors.New("message not found.")
var ErrIdInUse = errors.New("message id already in use.")
var ErrDeleteHandleInvalid = errors.New("invalid delete handler.")

func (qc *QueueCore) signalReady() {
	select {
	case qc.readySignal <- struct{}{}:
	default:
	}
}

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
	}

	if err := qc.TrackMessage(msg); err != nil {
		return err
	}

	if state == READY {
		qc.AddToReady(msg)
	} else {
		qc.AddToDelay(msg)
	}

	return nil
}

// Returns a safe copy of the message that we got, so race conditions do not show up.
func (qc *QueueCore) PopMessage() (Message, bool, bool) {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	msg, ok := qc.RemoveValidMessageFromReady()
	if ok && msg != nil {
		finMessage := *msg
		finMessage.DeleteHandle = qc.getDeleteHandle(msg)

		qc.AddToHidden(msg)
		return finMessage, true, len(qc.ReadyMessages) > 0
	}

	return Message{}, false, false
}

func (qc *QueueCore) DeleteMessage(id uint64, deleteHandle DeleteHandle) error {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	if msg, ok := qc.Messages[id]; ok && msg.Deleted == false {
		if qc.checkDeleteHandle(msg, deleteHandle) {
			qc.Messages[id].Deleted = true
			msg.Data = nil
			delete(qc.Messages, id)
			return nil
		} else {
			return ErrDeleteHandleInvalid
		}
	}

	return fmt.Errorf("Message %d was not found for deletion: %w", id, ErrNoSuchMessage)
}

func (qc *QueueCore) PollMessage() (Message, bool) {
	timer := time.NewTimer(qc.Config.PollTime)
	defer timer.Stop()
	for {
		msg, ok, more := qc.PopMessage()
		if ok {
			if more {
				qc.signalReady()
			}
			return msg, ok
		} else {
			select {
			case <-qc.readySignal:
			case <-timer.C:
				return Message{}, false
			}
		}
	}
}

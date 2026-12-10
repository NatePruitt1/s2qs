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

type QueueCore struct {
	Messages        map[uint64]*Message
	ReadyMessages   mpmc.RingBuffer[uint64]
	DelayedMessages MessageHeap
	HiddenMessages  MessageHeap
	CurrId          atomic.Uint64
	Salt            string
	Config          QueueConfig
	Lock            sync.RWMutex
}

var ErrNoSuchMessage = errors.New("message not found.")

func (qc *QueueCore) getId() uint64 {
	return qc.CurrId.Add(1)
}

func (qc *QueueCore) AddData(data json.RawMessage) {
	nId := qc.getId()
	state := READY
	if qc.Config.MessageDelay != 0 {
		state = DELAYED
	}

	qc.Messages[nId] = NewMessage(nId, data, state, qc.Config)
	if state == READY {
		qc.ReadyMessages.Enqueue(nId)
	} else {
		qc.DelayedMessages.PushId(nId)
	}
}

func (qc *QueueCore) PopMessage() (uint64, bool) {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	for !qc.ReadyMessages.IsEmpty() {
		id, err := qc.ReadyMessages.Dequeue()
		if err != nil {
			return 0, false
		}

		if _, ok := qc.Messages[id]; ok {
			qc.Messages[id].State = DELAYED
			qc.Messages[id].ReadyTime = time.Now().Add(qc.Config.VisibilityTimeout)
			qc.DelayedMessages.PushId(id)
			return id, true
		}
	}

	return 0, false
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

package internal

import (
	"time"
)

func (qc *QueueCore) Reap() {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	reapTime := time.Now()

	// Mark all expired messages as deleted.
	msg, ok := qc.ExpireList.PeekMsg()
	for ok && reapTime.After(msg.ExpireTime) {
		// Remove the top expired message
		qc.ExpireList.PopMsg()
		msg.Deleted = true

		if msg.State == READY {
			qc.PopReadySemaNonBlocking()
		}

		// Peek the next message, for loop check sees if it is expired.
		msg, ok = qc.ExpireList.PeekMsg()
	}

	// Move all inflight messages that are not deleted into the ready queue. If the send count
	// is above the dlq count, send it to the DLQ and mark as deleted.
	msg, ok = qc.HiddenMessages.PeekMsg()
	for ok && reapTime.After(msg.ReadyTime) && msg.Deleted == false {
		msg = qc.HiddenMessages.PopMsg()

		if msg.SendCount >= uint64(qc.Config.DLQRetries) {
			msg.Deleted = true
			// We need to inject a callback to use to send to DLQ here. This callback should put the
			// message in a channel that then routes it to the correct channel.
			go qc.DLQFunc(qc.DLQId, *msg)
		} else {
			msg.SendCount += 1
			qc.AddToReady(msg)
		}

		msg, ok = qc.HiddenMessages.PeekMsg()
	}

	// Move all delayed messages that are ready into the ready queue.
	msg, ok = qc.DelayedMessages.PeekMsg()
	for ok && reapTime.After(msg.ReadyTime) && msg.Deleted == false {
		msg = qc.DelayedMessages.PopMsg()
		qc.AddToReady(msg)
		msg, ok = qc.DelayedMessages.PeekMsg()
	}

	// Drop all deleted messages from the map.
	for k, v := range qc.Messages {
		if v.Deleted == true {
			delete(qc.Messages, k)
		}
	}
}

package internal

import (
	"time"
)

func (qc *QueueCore) Reap() {
	qc.Lock.Lock()
	defer qc.Lock.Unlock()

	reapTime := time.Now()

	// Mark all expired messages as deleted.
	for msg, ok := qc.ExpireList.PeekMsg(); ok && reapTime.After(msg.ExpireTime); msg, ok = qc.ExpireList.PeekMsg() {
		qc.ExpireList.PopMsg()
		if msg.Deleted {
			continue
		}
		msg.Deleted = true
		delete(qc.Messages, msg.MessageId)
	}

	// Move all inflight messages that are not deleted into the ready queue. If the send count
	// is above the dlq count, send it to the DLQ and mark as deleted.
	for msg, ok := qc.HiddenMessages.PeekMsg(); ok && reapTime.After(msg.ReadyTime); msg, ok = qc.HiddenMessages.PeekMsg() {
		qc.HiddenMessages.PopMsg()
		if msg.Deleted {
			continue
		}

		if qc.Config.UseDLQ && msg.SendCount >= uint64(qc.Config.DLQRetries) {
			msg.Deleted = true
			delete(qc.Messages, msg.MessageId)
			// We need to inject a callback to use to send to DLQ here. This callback should put the
			// message in a channel that then routes it to the correct channel.
			go qc.DLQFunc(qc.DLQId, *msg)
		} else {
			msg.SendCount += 1
			qc.AddToReady(msg)
		}
	}

	// Move all delayed messages that are ready into the ready queue.
	for msg, ok := qc.DelayedMessages.PeekMsg(); ok && reapTime.After(msg.ReadyTime); msg, ok = qc.DelayedMessages.PeekMsg() {
		qc.DelayedMessages.PopMsg()
		if msg.Deleted {
			continue
		}
		qc.AddToReady(msg)
	}

	// Drop all deleted messages from the expiry heap.
	// This is inefficient but it avoids the worst case scenario for message garbage collection on every message.
	qc.ExpireList.Compact()

}

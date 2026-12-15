package internal

import (
	"time"
)

func (q *QueueCore) TrackMessage(msg *Message) error {
	if _, ok := q.Messages[msg.MessageId]; ok {
		return ErrIdInUse
	}

	q.Messages[msg.MessageId] = msg

	q.ExpireList.PushMsg(msg)

	return nil
}

func (q *QueueCore) AddToReady(msg *Message) {
	msg.State = READY
	q.signalReady()
	q.ReadyMessages = append(q.ReadyMessages, msg)
}

func (q *QueueCore) RemoveValidMessageFromReady() (*Message, bool) {
	for len(q.ReadyMessages) > 0 {
		msg := q.ReadyMessages[0]
		q.ReadyMessages[0] = nil
		q.ReadyMessages = q.ReadyMessages[1:]

		if _, ok := q.Messages[msg.MessageId]; ok && msg.Deleted == false {
			return msg, true
		}
	}

	return nil, false
}

func (q *QueueCore) AddToDelay(msg *Message) {
	msg.State = DELAYED
	msg.ReadyTime = time.Now().Add(q.Config.MessageDelay)
	q.DelayedMessages.PushMsg(msg)
}

func (q *QueueCore) AddToHidden(msg *Message) {
	msg.State = HIDDEN
	msg.ReadyTime = time.Now().Add(q.Config.VisibilityTimeout)
	q.HiddenMessages.PushMsg(msg)
}

package internal

import (
	"log"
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
	log.Printf("Pushing Message")
	q.ReadyMessageSema <- 1
	q.ReadyMessages.Enqueue(msg)
}

func (q *QueueCore) RemoveValidMessageFromReady() (*Message, bool) {
	for !q.ReadyMessages.IsEmpty() {
		msg, err := q.ReadyMessages.Dequeue()
		if err != nil {
			return nil, false
		}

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

func (q *QueueCore) PopReadySemaNonBlocking() bool {
	select {
	case _, ok := <-q.ReadyMessageSema:
		return ok
	default:
		return false
	}
}

package internal

import (
	"container/heap"
	"slices"
	"time"
)

type MessageHeap struct {
	items []*Message
	key   func(*Message) time.Time
}

func NewReadyTimeHeap(capacity int) MessageHeap {
	return MessageHeap{
		items: make([]*Message, 0, capacity),
		key:   func(m *Message) time.Time { return m.ReadyTime },
	}
}

func NewExpireTimeHeap(capacity int) MessageHeap {
	return MessageHeap{
		items: make([]*Message, 0, capacity),
		key:   func(m *Message) time.Time { return m.ExpireTime },
	}
}

func (h MessageHeap) Len() int           { return len(h.items) }
func (h MessageHeap) Less(i, j int) bool { return h.key(h.items[i]).Before(h.key(h.items[j])) } // Use > for a max-heap
func (h MessageHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }

func (h *MessageHeap) Push(x any) {
	h.items = append(h.items, x.(*Message))
}

func (h *MessageHeap) Pop() any {
	n := len(h.items) - 1
	m := h.items[n]
	h.items[n] = nil
	h.items = h.items[:n]
	return m
}

func (h *MessageHeap) PushMsg(x *Message) {
	heap.Push(h, x)
}

func (h *MessageHeap) PopMsg() *Message {
	return heap.Pop(h).(*Message)
}

func (h *MessageHeap) PeekMsg() (*Message, bool) {
	if h.Len() == 0 {
		return nil, false
	} else {
		return h.items[0], true
	}
}

func (h *MessageHeap) Compact() {
	h.items = slices.DeleteFunc(h.items, func(m *Message) bool { return m.Deleted })
	heap.Init(h)
}

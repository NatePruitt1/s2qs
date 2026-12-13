package reworkinternal

type MessageHeap []*Message

func (h MessageHeap) Len() int           { return len(h) }
func (h MessageHeap) Less(i, j int) bool { return h[i].ReadyTime.Before(h[j].ReadyTime) } // Use > for a max-heap
func (h MessageHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *MessageHeap) Push(x any) {
	*h = append(*h, x.(*Message))
}

func (h *MessageHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

func (h *MessageHeap) PushMsg(x *Message) {
	h.Push(x)
}

func (h *MessageHeap) PopMsg() *Message {
	return h.Pop().(*Message)
}

func (h *MessageHeap) PeekMsg() (*Message, bool) {
	if h.Len() == 0 {
		return nil, false
	} else {
		return (*h)[0], true
	}
}

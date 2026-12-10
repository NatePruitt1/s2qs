package reworkinternal

type MessageHeap []uint64

func (h MessageHeap) Len() int           { return len(h) }
func (h MessageHeap) Less(i, j int) bool { return h[i] < h[j] } // Use > for a max-heap
func (h MessageHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *MessageHeap) Push(x any) {
	*h = append(*h, x.(uint64))
}

func (h *MessageHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

func (h *MessageHeap) PushId(x uint64) {
	h.Push(x)
}

func (h *MessageHeap) PopId() uint64 {
	return h.Pop().(uint64)
}

func (h *MessageHeap) PeekId() (uint64, bool) {
	if h.Len() == 0 {
		return 0, false
	} else {
		return (*h)[0], true
	}
}

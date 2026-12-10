package internal

import (
	"encoding/binary"
	"time"
)

type uint128BE [16]byte

const MAX_BYTE = ^byte(0)

func FromUint64s(hi, lo uint64) uint128BE {
	var u uint128BE
	binary.BigEndian.PutUint64(u[0:8], hi)
	binary.BigEndian.PutUint64(u[8:16], lo)
	return u
}

func (u *uint128BE) LoadUint64s(hi, lo uint64) {
	binary.BigEndian.PutUint64(u[0:8], hi)
	binary.BigEndian.PutUint64(u[8:16], lo)
}

func (u *uint128BE) AddOne() {
	for i := 15; i >= 0; i-- {
		u[i] += 1
		if u[i] != 0 {
			break
		}
	}
}

type Message struct {
	SeqID                uint128BE `json:"message_id"`
	Retries              int       `json:"-"`
	DelayStartTimestamp  time.Time `json:"-"`
	ExpireStartTimestamp time.Time `json:"-"`
	HiddenStartTimestamp time.Time `json:"-"`
	Data                 []byte    `json:"data"`
}

func NewMessage(seqId uint128BE, data []byte, delayStart time.Time, expireStart time.Time) Message {
	return Message{
		SeqID:                seqId,
		Retries:              0,
		DelayStartTimestamp:  delayStart,
		ExpireStartTimestamp: expireStart,
		Data:                 data,
	}
}

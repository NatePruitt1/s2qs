package internal

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
)

type DeleteHandle [sha256.Size]byte

func (qc *QueueCore) getDeleteHandle(msg *Message) DeleteHandle {
	hasher := sha256.New()

	var idBuf [8]byte
	var sendCountBuf [8]byte

	binary.BigEndian.PutUint64(idBuf[:], msg.MessageId)
	binary.BigEndian.PutUint64(sendCountBuf[:], msg.SendCount)

	hasher.Write(idBuf[:])
	hasher.Write(sendCountBuf[:])
	hasher.Write([]byte(qc.Salt))

	var hash DeleteHandle
	hasher.Sum(hash[:0])
	return hash
}

func (qc *QueueCore) checkDeleteHandle(msg *Message, hash DeleteHandle) bool {
	msgHash := qc.getDeleteHandle(msg)

	return msgHash == hash
}

func (h DeleteHandle) MarshalText() ([]byte, error) {
	buf := make([]byte, base64.StdEncoding.EncodedLen(len(h)))
	base64.StdEncoding.Encode(buf, h[:])
	return buf, nil
}

func (h *DeleteHandle) UnmarshalText(text []byte) error {
	if len(text) != base64.StdEncoding.EncodedLen(len(h)) {
		return fmt.Errorf("invalid hash length: got %d chars, want %d", len(text), base64.StdEncoding.EncodedLen(len(h)))
	}

	// Decode into a temporary buffer to prevent trailing garbage bytes
	var decoded [36]byte // StdEncoding.DecodedLen(44) is 33; 36 gives safe headroom
	n, err := base64.StdEncoding.Decode(decoded[:], text)
	if err != nil {
		return fmt.Errorf("invalid base64 hash: %w", err)
	}
	if n != len(h) {
		return fmt.Errorf("invalid decoded hash length: got %d bytes, want %d", n, len(h))
	}

	copy(h[:], decoded[:sha256.Size])
	return nil
}

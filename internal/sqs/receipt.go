package sqs

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"strings"
)

// A receipt handle names the queue that issued it, the message and a random
// part, so that a handle this queue could never have issued is told apart
// from one that is merely stale: SQS answers ReceiptHandleIsInvalid to the
// first and accepts the second (DeleteMessage deletes nothing).

const receiptVersion = "stratus-rh1"

// newReceipt makes a fresh receipt handle for m, received from q.
func (q *queue) newReceipt(m *message) string {
	var nonce [16]byte
	_, _ = rand.Read(nonce[:])
	raw := receiptVersion + "\x00" + q.name + "\x00" + m.id + "\x00" + hex.EncodeToString(nonce[:])
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// issued tells whether the receipt handle has the form of one q issues,
// current or not.
func (q *queue) issued(receipt string) bool {
	raw, err := base64.RawURLEncoding.DecodeString(receipt)
	if err != nil {
		return false
	}
	parts := strings.Split(string(raw), "\x00")
	return len(parts) == 4 && parts[0] == receiptVersion && parts[1] == q.name && parts[2] != "" && len(parts[3]) == 32
}

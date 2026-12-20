package dynamodb

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

const (
	// idempotencyWindow is how long a ClientRequestToken stays valid after
	// the first request that used it completed.
	idempotencyWindow = 10 * time.Minute
	maxTokenLength    = 36
)

// usedToken is a ClientRequestToken a successful TransactWriteItems used:
// what the request was, without its token, and when it completed. Tokens
// live in memory only: a ten-minute window is not worth a snapshot.
type usedToken struct {
	request [sha256.Size]byte
	at      time.Time
}

// requestFingerprint identifies a TransactWriteItems request by all of its
// parameters but the token, however its JSON was laid out.
func requestFingerprint(body []byte) ([sha256.Size]byte, error) {
	var request map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&request); err != nil {
		return [sha256.Size]byte{}, err
	}
	delete(request, "ClientRequestToken")
	canonical, err := json.Marshal(request) // map keys are written sorted
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(canonical), nil
}

func checkClientRequestToken(token *string) error {
	if token == nil {
		return nil
	}
	if n := len(*token); n < 1 || n > maxTokenLength {
		return errValidation("1 validation error detected: Value '%s' at 'clientRequestToken' failed to satisfy "+
			"constraint: Member must have length less than or equal to %d and greater than or equal to 1",
			*token, maxTokenLength)
	}
	return nil
}

// usedBefore looks the request's token up among those used in the last ten
// minutes: replay tells that this very request already succeeded, so it must
// change nothing; a token used by another request is an
// IdempotentParameterMismatchException. The caller holds the lock.
func (s *Service) usedBefore(token *string, request [sha256.Size]byte) (replay bool, err error) {
	now := s.clock.Now()
	for t, used := range s.tokens {
		if !now.Before(used.at.Add(idempotencyWindow)) {
			delete(s.tokens, t)
		}
	}
	if token == nil {
		return false, nil
	}
	used, ok := s.tokens[*token]
	if !ok {
		return false, nil
	}
	if used.request != request {
		return false, errIdempotentParameterMismatch()
	}
	return true, nil
}

// remember records that a request with token succeeded; the caller holds the
// lock.
func (s *Service) remember(token *string, request [sha256.Size]byte) {
	if token != nil {
		s.tokens[*token] = usedToken{request: request, at: s.clock.Now()}
	}
}

// replayCapacity is the ConsumedCapacity of a repeated TransactWriteItems:
// the request writes nothing, and DynamoDB reports the read capacity units of
// reading its items, counted here as a transactional read of each. A table
// deleted since is left out. The caller holds the lock.
func (s *Service) replayCapacity(in transactWriteItemsInput, mode string) []consumedCapacity {
	ct := newCapacityTracker()
	for _, item := range in.TransactItems {
		for _, a := range []*transactAction{item.ConditionCheck, item.Put, item.Delete, item.Update} {
			if a == nil {
				continue
			}
			t, err := s.table(a.TableName)
			if err != nil {
				continue
			}
			key := a.Key
			if a.Item != nil {
				key = t.keyOf(a.Item)
			}
			ct.named(t, a.TableName)
			ct.addRead(t, nil, attr.ItemSize(t.get(key)), true, 2.0)
		}
	}
	return ct.list(mode)
}

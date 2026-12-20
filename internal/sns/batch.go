package sns

import (
	"errors"
	"regexp"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const maxBatchEntries = 10

var validBatchID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

// BatchEntry is one message of PublishBatch.
type BatchEntry struct {
	ID string
	PublishInput
}

// BatchSuccess is a message of a batch that was published.
type BatchSuccess struct {
	ID             string
	MessageID      string
	SequenceNumber string
}

// BatchFailure is a message of a batch that was refused.
type BatchFailure struct {
	ID          string
	Code        string // the query protocol's code, for example InvalidParameter
	Message     string
	SenderFault bool
}

// BatchResult is what PublishBatch did with each entry.
type BatchResult struct {
	Successful []BatchSuccess
	Failed     []BatchFailure
}

// PublishBatch publishes up to ten messages to a topic, each as Publish
// would; a message that is refused is reported in Failed and does not stop
// the others.
func (s *Service) PublishBatch(topicARN string, entries []BatchEntry) (BatchResult, error) {
	if len(entries) == 0 {
		return BatchResult{}, errEmptyBatch()
	}
	if len(entries) > maxBatchEntries {
		return BatchResult{}, errTooManyEntries()
	}
	seen := map[string]bool{}
	for _, e := range entries {
		if !validBatchID.MatchString(e.ID) {
			return BatchResult{}, errInvalidBatchEntryID()
		}
		if seen[e.ID] {
			return BatchResult{}, errBatchIDsNotDistinct()
		}
		seen[e.ID] = true
	}
	s.mu.Lock()
	t, err := s.topicByARNLocked(topicARN)
	if err != nil {
		s.mu.Unlock()
		return BatchResult{}, err
	}
	size := 0
	for _, e := range entries {
		size += messageSize(e.Message, e.Attributes)
	}
	if size > t.maxMessageBytes() {
		s.mu.Unlock()
		return BatchResult{}, errBatchTooLong()
	}
	var result BatchResult
	var batches [][]job
	for _, e := range entries {
		out, jobs, err := s.publishLocked(t, e.PublishInput)
		if err != nil {
			var apiErr *awsapi.Error
			if !errors.As(err, &apiErr) {
				apiErr = &awsapi.Error{Code: "InternalError", QueryCode: "InternalError", Message: err.Error()}
			}
			result.Failed = append(result.Failed, BatchFailure{
				ID: e.ID, Code: apiErr.QueryCode, Message: apiErr.Message, SenderFault: apiErr.Status < 500,
			})
			continue
		}
		result.Successful = append(result.Successful, BatchSuccess{ID: e.ID, MessageID: out.MessageID, SequenceNumber: out.SequenceNumber})
		if jobs != nil {
			batches = append(batches, jobs)
		}
	}
	ticket := uint64(0)
	if t.order != nil && batches != nil {
		ticket = t.order.ticketLocked()
	}
	order := t.order
	s.mu.Unlock()
	if batches != nil {
		s.dispatch(order, ticket, batches)
	}
	return result, nil
}

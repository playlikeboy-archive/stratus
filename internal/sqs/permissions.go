package sqs

import (
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
)

// AddPermission and RemovePermission edit the queue's Policy attribute, one
// statement per label, as SQS does. The policy is stored and returned; it is
// evaluated only with IAM enforcement on.

var (
	validLabel   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)
	validAccount = regexp.MustCompile(`^[0-9]{12}$`)
)

// permissionActions are the actions AddPermission accepts, without the "SQS:" prefix.
var permissionActions = []string{
	"*", "SendMessage", "ReceiveMessage", "DeleteMessage", "ChangeMessageVisibility",
	"GetQueueAttributes", "GetQueueUrl", "ListDeadLetterSourceQueues", "PurgeQueue",
}

type addPermissionInput struct {
	QueueUrl      string //nolint:revive // the wire name
	Label         string
	AWSAccountIds []string
	Actions       []string
}

type removePermissionInput struct {
	QueueUrl string //nolint:revive // the wire name
	Label    string
}

func (s *Service) addPermission(_ *http.Request, in addPermissionInput) (any, error) {
	return empty{}, s.AddPermission(queueName(in.QueueUrl), in.Label, in.AWSAccountIds, in.Actions)
}

func (s *Service) removePermission(_ *http.Request, in removePermissionInput) (any, error) {
	return empty{}, s.RemovePermission(queueName(in.QueueUrl), in.Label)
}

// AddPermission adds a statement labelled label to the queue's policy, letting
// the accounts perform the actions.
func (s *Service) AddPermission(name, label string, accountIDs, actions []string) error {
	if label == "" {
		return errMissingParameter("Label")
	}
	if !validLabel.MatchString(label) {
		return errInvalidParameter("Value " + label + " for parameter Label is invalid. " +
			"Reason: Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length.")
	}
	if len(accountIDs) == 0 {
		return errMissingParameter("AWSAccountId")
	}
	if len(actions) == 0 {
		return errMissingParameter("ActionName")
	}
	principals := make([]string, 0, len(accountIDs))
	for _, id := range accountIDs {
		if !validAccount.MatchString(id) {
			return errInvalidParameter("Value " + id + " for parameter AWSAccountId is invalid. Reason: Invalid value.")
		}
		principals = append(principals, "arn:aws:iam::"+id+":root")
	}
	qualified := make([]string, 0, len(actions))
	for _, a := range actions {
		if !slices.Contains(permissionActions, a) {
			return errInvalidParameter("Value " + a + " for parameter ActionName is invalid. " +
				"Reason: Please refer to the appropriate WSDL for a list of valid actions.")
		}
		qualified = append(qualified, "SQS:"+a)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return err
	}
	policy, err := policyOf(q)
	if err != nil {
		return err
	}
	if policy == nil {
		policy = map[string]any{"Version": "2008-10-17", "Id": s.arn(name) + "/SQSDefaultPolicy"}
	}
	statements, err := statementsOf(policy)
	if err != nil {
		return err
	}
	for _, st := range statements {
		if st["Sid"] == label {
			return errInvalidParameter("Value " + label + " for parameter Label is invalid. Reason: Already exists.")
		}
	}
	var principal any = principals
	if len(principals) == 1 {
		principal = principals[0]
	}
	var action any = qualified
	if len(qualified) == 1 {
		action = qualified[0]
	}
	statements = append(statements, map[string]any{
		"Sid": label, "Effect": "Allow", "Principal": map[string]any{"AWS": principal},
		"Action": action, "Resource": s.arn(name),
	})
	return s.setPolicyLocked(q, policy, statements)
}

// RemovePermission removes the statement labelled label from the queue's policy.
func (s *Service) RemovePermission(name, label string) error {
	if label == "" {
		return errMissingParameter("Label")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	q, err := s.queueLocked(name)
	if err != nil {
		return err
	}
	policy, err := policyOf(q)
	if err != nil {
		return err
	}
	notFound := errInvalidParameter("Value " + label + " for parameter Label is invalid. Reason: can't find label.")
	if policy == nil {
		return notFound
	}
	statements, err := statementsOf(policy)
	if err != nil {
		return err
	}
	kept := slices.DeleteFunc(slices.Clone(statements), func(st map[string]any) bool { return st["Sid"] == label })
	if len(kept) == len(statements) {
		return notFound
	}
	return s.setPolicyLocked(q, policy, kept)
}

// policyOf decodes the queue's Policy attribute; nil when it has none.
func policyOf(q *queue) (map[string]any, error) {
	raw := q.cfg.stored["Policy"]
	if raw == "" {
		return nil, nil
	}
	var policy map[string]any
	if err := json.Unmarshal([]byte(raw), &policy); err != nil {
		return nil, errInvalidAttributeValue("Policy", "the queue's policy is not valid JSON.")
	}
	return policy, nil
}

// statementsOf reads the Statement of a policy, an object or a list of objects.
func statementsOf(policy map[string]any) ([]map[string]any, error) {
	switch v := policy["Statement"].(type) {
	case nil:
		return nil, nil
	case map[string]any:
		return []map[string]any{v}, nil
	case []any:
		out := make([]map[string]any, 0, len(v))
		for _, item := range v {
			st, ok := item.(map[string]any)
			if !ok {
				return nil, errInvalidAttributeValue("Policy", "a statement is not an object.")
			}
			out = append(out, st)
		}
		return out, nil
	}
	return nil, errInvalidAttributeValue("Policy", "Statement is neither an object nor a list.")
}

// setPolicyLocked stores policy with the statements; no statement left removes the attribute.
func (s *Service) setPolicyLocked(q *queue, policy map[string]any, statements []map[string]any) error {
	next := q.cfg
	next.stored = make(map[string]string, len(q.cfg.stored))
	for k, v := range q.cfg.stored {
		next.stored[k] = v
	}
	if len(statements) == 0 {
		delete(next.stored, "Policy")
	} else {
		policy["Statement"] = statements
		encoded, err := json.Marshal(policy)
		if err != nil {
			return err
		}
		next.stored["Policy"] = string(encoded)
	}
	q.cfg = next
	q.modifiedAt = s.clock.Now()
	return nil
}

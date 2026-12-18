package kinesis

import (
	"encoding/json"
	"slices"
	"sort"
	"strings"
)

// onDemandStreamLimit is Kinesis's default limit of ON_DEMAND streams per
// account, reported by DescribeLimits; the emulator does not enforce it.
const onDemandStreamLimit = 50

// shardLevelMetrics are the enhanced monitoring metrics, as "ALL" expands.
var shardLevelMetrics = []string{
	"IncomingBytes", "IncomingRecords", "OutgoingBytes", "OutgoingRecords",
	"WriteProvisionedThroughputExceeded", "ReadProvisionedThroughputExceeded", "IteratorAgeMilliseconds",
}

// metricList is a copy of the enabled metrics, never nil. The caller holds st.mu.
func (st *stream) metricList() []string { return append([]string{}, st.metrics...) }

type updateStreamModeInput struct {
	StreamARN         string
	StreamModeDetails *modeDetails
}

// updateStreamMode switches the capacity mode at once; the shards stay as
// they are.
func (s *Service) updateStreamMode(in updateStreamModeInput) (any, error) {
	if in.StreamARN == "" {
		return nil, errConstraint("streamARN", "Member must not be null")
	}
	if in.StreamModeDetails == nil {
		return nil, errConstraint("streamModeDetails", "Member must not be null")
	}
	mode := in.StreamModeDetails.StreamMode
	if mode != modeProvisioned && mode != modeOnDemand {
		return nil, errConstraint("streamModeDetails.streamMode", "Member must satisfy enum value set: [PROVISIONED, ON_DEMAND]")
	}
	st, err := s.lookup("", in.StreamARN)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.deleted {
		return nil, s.gone(st)
	}
	st.mode = mode
	return empty{}, nil
}

func (s *Service) describeLimits(struct{}) (any, error) {
	open, onDemand := 0, 0
	for _, st := range s.snapshot() {
		st.mu.RLock()
		open += st.openCount()
		if st.mode == modeOnDemand {
			onDemand++
		}
		st.mu.RUnlock()
	}
	return map[string]int{
		"ShardLimit": maxTotalShards, "OpenShardCount": open,
		"OnDemandStreamCount": onDemand, "OnDemandStreamCountLimit": onDemandStreamLimit,
	}, nil
}

type monitoringInput struct {
	streamRef
	ShardLevelMetrics []string
}

func (s *Service) enableEnhancedMonitoring(in monitoringInput) (any, error) {
	return s.setMonitoring(in, true)
}

func (s *Service) disableEnhancedMonitoring(in monitoringInput) (any, error) {
	return s.setMonitoring(in, false)
}

// setMonitoring records the metrics; the emulator publishes none.
func (s *Service) setMonitoring(in monitoringInput, enable bool) (any, error) {
	if len(in.ShardLevelMetrics) < 1 || len(in.ShardLevelMetrics) > len(shardLevelMetrics) {
		return nil, errConstraint("shardLevelMetrics", "Member must have length less than or equal to 7 and greater than or equal to 1")
	}
	var change []string
	for _, m := range in.ShardLevelMetrics {
		switch {
		case m == "ALL":
			change = append(change, shardLevelMetrics...)
		case slices.Contains(shardLevelMetrics, m):
			change = append(change, m)
		default:
			return nil, errConstraint("shardLevelMetrics", "Member must satisfy enum value set: [IncomingBytes, IncomingRecords, "+
				"OutgoingBytes, OutgoingRecords, WriteProvisionedThroughputExceeded, ReadProvisionedThroughputExceeded, IteratorAgeMilliseconds, ALL]")
		}
	}
	st, err := s.resolve(in.streamRef)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.deleted {
		return nil, s.gone(st)
	}
	current := st.metricList()
	next := slices.DeleteFunc(st.metricList(), func(m string) bool { return slices.Contains(change, m) })
	if enable {
		next = append(next, change...)
	}
	sort.Strings(next)
	st.metrics = slices.Compact(next)
	return map[string]any{
		"StreamName": st.name, "StreamARN": st.arn,
		"CurrentShardLevelMetrics": current, "DesiredShardLevelMetrics": st.metricList(),
	}, nil
}

// resource is what a resource ARN names: a stream, or a consumer of it.
type resource struct {
	st       *stream
	consumer string // the consumer's ARN; empty for the stream itself
}

func (s *Service) resolveResource(arn string) (resource, error) {
	if arn == "" {
		return resource{}, errConstraint("resourceARN", "Member must not be null")
	}
	if strings.Contains(arn, "/consumer/") {
		st, consumerARN, err := s.resolveConsumer(consumerRef{ConsumerARN: arn})
		return resource{st: st, consumer: consumerARN}, err
	}
	st, err := s.lookup("", arn)
	return resource{st: st}, err
}

// tagsOf returns the resource's tags and a setter of them, or an
// error when the resource is gone. The caller holds st.mu.
func (s *Service) tagsOf(res resource) (map[string]string, func(map[string]string), error) {
	if res.st.deleted {
		return nil, nil, s.gone(res.st)
	}
	if res.consumer == "" {
		return res.st.tags, func(m map[string]string) { res.st.tags = m }, nil
	}
	c := res.st.findConsumer(res.consumer)
	if c == nil {
		return nil, nil, s.consumerNotFound(res.consumer)
	}
	return c.tags, func(m map[string]string) { c.tags = m }, nil
}

type tagResourceInput struct {
	ResourceARN string
	Tags        map[string]string
}

func (s *Service) tagResource(in tagResourceInput) (any, error) {
	if len(in.Tags) == 0 {
		return nil, errConstraint("tags", "Member must have length greater than or equal to 1")
	}
	res, err := s.resolveResource(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	res.st.mu.Lock()
	defer res.st.mu.Unlock()
	tags, set, err := s.tagsOf(res)
	if err != nil {
		return nil, err
	}
	merged := len(tags)
	for k := range in.Tags {
		if _, ok := tags[k]; !ok {
			merged++
		}
	}
	if merged > maxTags {
		return nil, errLimitExceeded("A resource can have at most 50 tags.")
	}
	if tags == nil {
		tags = map[string]string{}
		set(tags)
	}
	for k, v := range in.Tags {
		tags[k] = v
	}
	return empty{}, nil
}

type untagResourceInput struct {
	ResourceARN string
	TagKeys     []string
}

func (s *Service) untagResource(in untagResourceInput) (any, error) {
	res, err := s.resolveResource(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	res.st.mu.Lock()
	defer res.st.mu.Unlock()
	tags, _, err := s.tagsOf(res)
	if err != nil {
		return nil, err
	}
	for _, k := range in.TagKeys {
		delete(tags, k)
	}
	return empty{}, nil
}

type resourceARNInput struct {
	ResourceARN string
}

func (s *Service) listTagsForResource(in resourceARNInput) (any, error) {
	res, err := s.resolveResource(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	res.st.mu.RLock()
	defer res.st.mu.RUnlock()
	tags, _, err := s.tagsOf(res)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]tag, 0, len(keys))
	for _, k := range keys {
		out = append(out, tag{Key: k, Value: tags[k]})
	}
	return map[string]any{"Tags": out}, nil
}

// policyOf points at the resource's policy. The caller holds st.mu.
func (s *Service) policyOf(res resource) (*string, error) {
	if res.st.deleted {
		return nil, s.gone(res.st)
	}
	if res.consumer == "" {
		return &res.st.policy, nil
	}
	c := res.st.findConsumer(res.consumer)
	if c == nil {
		return nil, s.consumerNotFound(res.consumer)
	}
	return &c.policy, nil
}

type putPolicyInput struct {
	ResourceARN string
	Policy      string
}

// putResourcePolicy stores the policy as it is; the emulator checks no
// permission, so the policy grants and denies nothing.
func (s *Service) putResourcePolicy(in putPolicyInput) (any, error) {
	var doc map[string]any
	if in.Policy == "" {
		return nil, errConstraint("policy", "Member must not be null")
	}
	if err := json.Unmarshal([]byte(in.Policy), &doc); err != nil {
		return nil, errInvalidArgument("The policy is not a valid JSON document.")
	}
	res, err := s.resolveResource(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	res.st.mu.Lock()
	defer res.st.mu.Unlock()
	p, err := s.policyOf(res)
	if err != nil {
		return nil, err
	}
	*p = in.Policy
	return empty{}, nil
}

// getResourcePolicy answers "{}" for a resource without a policy.
func (s *Service) getResourcePolicy(in resourceARNInput) (any, error) {
	res, err := s.resolveResource(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	res.st.mu.RLock()
	defer res.st.mu.RUnlock()
	p, err := s.policyOf(res)
	if err != nil {
		return nil, err
	}
	policy := *p
	if policy == "" {
		policy = "{}"
	}
	return map[string]string{"Policy": policy}, nil
}

func (s *Service) deleteResourcePolicy(in resourceARNInput) (any, error) {
	res, err := s.resolveResource(in.ResourceARN)
	if err != nil {
		return nil, err
	}
	res.st.mu.Lock()
	defer res.st.mu.Unlock()
	p, err := s.policyOf(res)
	if err != nil {
		return nil, err
	}
	*p = ""
	return empty{}, nil
}

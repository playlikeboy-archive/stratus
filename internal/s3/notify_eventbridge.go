package s3

import (
	"encoding/json"
	"fmt"
	"strings"
)

// SetEventBridgeNotifier sets the function that puts an S3 event on the
// default EventBridge bus, for the buckets whose notification configuration
// has an EventBridgeConfiguration. It is called outside the service's lock
// with the detail type ("Object Created", "Object Deleted"), the bucket's ARN
// and the event's detail as JSON; its error is ignored, as S3 delivers
// events asynchronously.
func (s *Service) SetEventBridgeNotifier(fn func(detailType, bucketARN, detail string) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.eventBridgeNotifier = fn
}

// eventBridgeConfig is the EventBridgeConfiguration of the Go API's options.
func eventBridgeConfig(opts BucketOptions) *struct{} {
	if !opts.EventBridge {
		return nil
	}
	return &struct{}{}
}

// eventBridgeEventsLocked builds the EventBridge event about o, if the
// bucket sends its events to EventBridge; the caller holds s.mu for writing.
func (s *Service) eventBridgeEventsLocked(b *bucket, o *object, eventName string, src eventSource) []delivery {
	fn := s.eventBridgeNotifier
	if fn == nil || b.notifications.EventBridge == nil {
		return nil
	}
	s.sequence++
	obj := map[string]any{"key": o.key, "sequencer": fmt.Sprintf("%016X", s.sequence)}
	if o.versionID != "" {
		obj["version-id"] = o.versionID
	}
	detail := map[string]any{
		"version":           "0",
		"bucket":            map[string]string{"name": b.name},
		"object":            obj,
		"request-id":        src.requestID,
		"requester":         s.identity.Account,
		"source-ip-address": src.sourceIP,
	}
	detailType := "Object Created"
	switch eventName {
	case eventPut:
		detail["reason"] = "PutObject"
	case eventCopy:
		detail["reason"] = "CopyObject"
	case eventComplete:
		detail["reason"] = "CompleteMultipartUpload"
	case eventDelete, eventDeleteMarker:
		detailType = "Object Deleted"
		detail["reason"] = "DeleteObject"
		detail["deletion-type"] = "Permanently Deleted"
		if eventName == eventDeleteMarker {
			detail["deletion-type"] = "Delete Marker Created"
		}
	default:
		return nil
	}
	if strings.HasPrefix(eventName, "ObjectCreated:") {
		obj["size"] = o.size()
		obj["etag"] = strings.Trim(o.etag, `"`)
	}
	body, _ := json.Marshal(detail) // plain maps always marshal
	return []delivery{{queueARN: s.bucketARN(b.name), body: string(body), notifier: func(bucketARN, detail string) error {
		return fn(detailType, bucketARN, detail)
	}}}
}

// Package s3 emulates Amazon S3 over its REST protocol with path-style
// addressing: buckets, versioned objects, multipart uploads, checksums,
// lifecycle expiration and queue notifications. Object bytes are kept in
// files of a data directory, everything else in memory.
package s3

import (
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

// validBucketName is the DNS-compatible bucket naming rule.
var validBucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// Service holds every bucket of one emulator. One RWMutex guards the state;
// it is only held while pointers are moved, never while a body is read or
// written: object bytes are immutable once stored.
//
// Bucket names are one namespace for every account, as in S3: the accounts
// of an emulator share the buckets, each through a Service of its own made
// by ForAccount. A bucket belongs to the account that created it; only
// ListBuckets and the summaries are narrowed to the caller's buckets.
type Service struct {
	// identity is the account this Service acts for: the owner of the
	// buckets it creates and the one whose buckets it lists.
	identity awsapi.Identity
	*shared
}

// shared is the state every account's Service of one emulator works on.
type shared struct {
	clock clock.Clock
	blobs *blobStore
	// home is the account the emulator started with: its buckets are saved
	// without an owner, as before there were accounts.
	home string
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector

	mu       sync.RWMutex
	buckets  map[string]*bucket
	notifier func(queueARN, messageBody string) error
	sequence uint64 // orders notification events

	// topicNotifier publishes an event message to an SNS topic.
	topicNotifier func(topicARN, messageBody string) error
	// eventBridgeNotifier puts an event on the default EventBridge bus.
	eventBridgeNotifier func(detailType, bucketARN, detail string) error
	// functionNotifier invokes a Lambda function with an event message.
	functionNotifier func(functionARN, messageBody string) error
	// functionExists tells whether a Lambda destination exists; nil when
	// Lambda is not wired, and then functions are not validated.
	functionExists func(functionARN string) bool
}

// BucketOptions configures a bucket created through the Go API.
type BucketOptions struct {
	// Versioning enables versioning from the start.
	Versioning bool
	// Lifecycle is the bucket's lifecycle configuration; ExpireLifecycle applies it.
	Lifecycle []LifecycleRule
	// Notifications are the queues told about object events.
	Notifications []QueueNotification
	// CORS is the bucket's CORS configuration, enforced on requests that carry an Origin.
	CORS []CORSRule
	// Policy is the bucket policy as JSON; it is evaluated only with IAM enforcement on.
	Policy string

	// objectLock, acl and ownership come from the headers of CreateBucket.
	objectLock bool
	acl        *aclPolicy
	ownership  string
	// TopicNotifications are the SNS topics told about object events.
	TopicNotifications []TopicNotification
	// EventBridge sends the bucket's object events to the default
	// EventBridge bus, as an EventBridgeConfiguration does.
	EventBridge bool
	// FunctionNotifications are the Lambda functions told about object events.
	FunctionNotifications []FunctionNotification
}

// LifecycleRule is one lifecycle rule. A rule applies to the keys under
// Prefix whose size is within the optional bounds.
type LifecycleRule struct {
	ID       string
	Prefix   string
	Disabled bool
	// ObjectSizeGreaterThan and ObjectSizeLessThan bound the object size; 0 is no bound.
	ObjectSizeGreaterThan int64
	ObjectSizeLessThan    int64
	// ExpirationDays expires current versions that many days after their
	// creation, rounded up to the next midnight UTC as S3 does; 0 is none.
	ExpirationDays int
	// ExpirationDate expires current versions from that instant; zero is none.
	ExpirationDate time.Time
	// ExpiredObjectDeleteMarker removes delete markers that no longer hide any version.
	ExpiredObjectDeleteMarker bool
	// NoncurrentDays removes versions that many days after they became noncurrent.
	NoncurrentDays int
	// NewerNoncurrentVersions (1 to 100) keeps that many of the newest
	// noncurrent versions out of NoncurrentDays expiry; 0 keeps none.
	NewerNoncurrentVersions int
	// AbortIncompleteUploadDays aborts multipart uploads that many days after initiation.
	AbortIncompleteUploadDays int
	// Tags restricts the rule to objects that carry all of these tags.
	Tags map[string]string `json:",omitempty"`
	// Transitions and NoncurrentVersionTransitions are stored and returned
	// but not applied: every object stays in STANDARD.
	Transitions                  []LifecycleTransition           `json:",omitempty"`
	NoncurrentVersionTransitions []LifecycleNoncurrentTransition `json:",omitempty"`
}

// LifecycleTransition is a Transition action: to StorageClass, Days after
// creation or from Date.
type LifecycleTransition struct {
	Days         *int       `json:",omitempty"`
	Date         *time.Time `json:",omitempty"`
	StorageClass string
}

// LifecycleNoncurrentTransition is a NoncurrentVersionTransition action.
type LifecycleNoncurrentTransition struct {
	NoncurrentDays          *int `json:",omitempty"`
	NewerNoncurrentVersions int  `json:",omitempty"`
	StorageClass            string
}

// QueueNotification sends object events of a bucket to a queue.
type QueueNotification struct {
	ID       string
	QueueARN string
	// Events are S3 event types, for example "s3:ObjectCreated:*" or
	// "s3:ObjectCreated:Put"; empty means "s3:ObjectCreated:*".
	Events []string
	// Prefix and Suffix filter the object keys; empty matches every key.
	Prefix string
	Suffix string
}

// ObjectOptions describes an object stored through the Go API.
type ObjectOptions struct {
	ContentType string
	// Metadata is the user metadata, sent back as x-amz-meta-<name> headers.
	Metadata map[string]string
}

// New returns an S3 service that keeps object bytes in files of dataDir, an
// existing directory it owns; the metadata stays in memory.
func New(identity awsapi.Identity, c clock.Clock, dataDir string) *Service {
	return &Service{identity: identity, shared: &shared{clock: c, blobs: newBlobStore(dataDir),
		home: identity.Account, buckets: map[string]*bucket{}}}
}

// ForAccount returns the S3 service of another account of the same
// emulator: it works on the same buckets, creates its own as that account
// and lists only those.
func (s *Service) ForAccount(account string) *Service {
	return &Service{identity: awsapi.Identity{Account: account, Region: s.identity.Region}, shared: s.shared}
}

// BucketOwner is the account that owns the bucket.
func (s *Service) BucketOwner(name string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.buckets[name]
	if !ok {
		return "", false
	}
	return b.owner, true
}

func (s *Service) Name() string { return "s3" }

// TargetPrefix is empty: S3 requests carry no X-Amz-Target header.
func (s *Service) TargetPrefix() string { return "" }

// Reset drops every bucket, of every account. The queue notifier stays: it is wiring, not state.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buckets = map[string]*bucket{}
}

// SetQueueNotifier sets the function that delivers an S3 event message to a
// queue. It is called outside the service's lock, once per matching queue
// configuration; its error is ignored, as S3 delivers events asynchronously.
func (s *Service) SetQueueNotifier(fn func(queueARN, messageBody string) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notifier = fn
}

// CreateBucket creates a bucket in the emulator's region.
func (s *Service) CreateBucket(name string, opts BucketOptions) error {
	if err := validateBucketName(name); err != nil {
		return err
	}
	if err := validateLifecycle(opts.Lifecycle); err != nil {
		return err
	}
	if err := validateBucketConfig(opts); err != nil {
		return err
	}
	notifications, err := notificationsWithFunctions(opts)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if have, ok := s.buckets[name]; ok {
		if have.owner != s.identity.Account {
			return errBucketTaken()
		}
		return errBucketExists()
	}
	b := newBucket(name, s.identity.Region, s.clock.Now())
	b.owner = s.identity.Account
	if opts.Versioning {
		b.versioning = versioningEnabled
	}
	b.lifecycle = slices.Clone(opts.Lifecycle)
	b.notifications = notifications
	b.cfg.CORS = slices.Clone(opts.CORS)
	b.cfg.Policy = opts.Policy
	b.cfg.ACL = opts.acl
	if opts.ownership != "" {
		b.cfg.setRaw("ownershipControls", ownershipDocument(opts.ownership))
	}
	if opts.objectLock {
		b.versioning = versioningEnabled
		b.cfg.ObjectLock = &objectLockConfig{}
	}
	s.buckets[name] = b
	return nil
}

// PutObject stores an object as a plain PutObject would, firing the
// bucket's ObjectCreated:Put notifications.
func (s *Service) PutObject(bucketName, key string, body []byte, opts ObjectOptions) error {
	if key == "" {
		return errInvalidArgument("The object key must not be empty.")
	}
	stored, err := s.blobs.put(body)
	if err != nil {
		return err
	}
	obj := &object{
		key:      key,
		body:     stored,
		etag:     etagOf(body),
		meta:     objectMeta{contentType: opts.ContentType, user: lowerKeys(opts.Metadata)},
		checksum: defaultChecksum(body),
	}
	_, err = s.store(bucketName, obj, writeCondition{}, eventPut, eventSource{})
	return err
}

func validateBucketName(name string) error {
	if !validBucketName.MatchString(name) || strings.Contains(name, "..") {
		return errInvalidBucketName()
	}
	return nil
}

// bucketOf returns a bucket; the caller holds s.mu.
func (s *Service) bucketOf(name string) (*bucket, error) {
	b, ok := s.buckets[name]
	if !ok {
		return nil, errNoSuchBucket()
	}
	return b, nil
}

func (s *Service) bucketARN(name string) string { return "arn:aws:s3:::" + name }

func lowerKeys(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[strings.ToLower(k)] = v
	}
	return out
}

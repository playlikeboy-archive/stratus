package s3

import "slices"

// EnsureBucket creates the bucket, or, when one of that name exists, as after
// a restore, gives it the options' versioning, lifecycle and notifications.
// Its objects stay. A versioned bucket the options do not version is
// suspended: S3 cannot make a bucket unversioned again.
func (s *Service) EnsureBucket(name string, opts BucketOptions) error {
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
	b, ok := s.buckets[name]
	if !ok {
		s.mu.Unlock()
		return s.CreateBucket(name, opts)
	}
	defer s.mu.Unlock()
	if b.owner != s.identity.Account {
		return errBucketTaken()
	}
	switch {
	case opts.Versioning:
		b.versioning = versioningEnabled
	case b.versioning == versioningEnabled:
		b.versioning = versioningSuspended
	}
	b.lifecycle = slices.Clone(opts.Lifecycle)
	b.notifications = notifications
	b.cfg.CORS = slices.Clone(opts.CORS)
	b.cfg.Policy = opts.Policy
	return nil
}

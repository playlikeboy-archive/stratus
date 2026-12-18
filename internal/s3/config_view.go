package s3

import (
	"maps"
	"slices"
)

// BucketConfigView is the configuration a bucket stores besides its
// versioning, lifecycle, notifications and tags, for the web panel to show.
type BucketConfigView struct {
	CORS   []CORSRule
	Policy string // the bucket policy as sent; empty: none
	// ObjectLock is set when the bucket has object lock; its mode, with days
	// or years, is the default retention of new versions.
	ObjectLock *ObjectLockView
	// Stored are the other configuration documents, as sent (XML), by their
	// subresource name: website, logging, encryption, replication, ...
	Stored map[string]string
	// Configurations are the ids of the configurations a bucket may hold
	// several of (analytics, metrics, inventory, intelligent-tiering), by
	// subresource, sorted.
	Configurations map[string][]string
	// Grants is the bucket ACL's grants as "grantee: permission"; empty when
	// the bucket keeps the default ACL.
	Grants []string
}

// ObjectLockView is a bucket's object lock default retention.
type ObjectLockView struct {
	Mode        string // empty: no default retention
	Days, Years int
}

// BucketConfig returns the stored configuration of a bucket.
func (s *Service) BucketConfig(name string) (BucketConfigView, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucketOf(name)
	if err != nil {
		return BucketConfigView{}, err
	}
	c := b.cfg
	v := BucketConfigView{CORS: slices.Clone(c.CORS), Policy: c.Policy, Stored: maps.Clone(c.Raw)}
	if c.ObjectLock != nil {
		v.ObjectLock = &ObjectLockView{Mode: c.ObjectLock.Mode, Days: c.ObjectLock.Days, Years: c.ObjectLock.Years}
	}
	for kind, byID := range c.IDConfigs {
		if len(byID) == 0 {
			continue
		}
		if v.Configurations == nil {
			v.Configurations = map[string][]string{}
		}
		v.Configurations[kind] = slices.Sorted(maps.Keys(byID))
	}
	if c.ACL != nil {
		for _, g := range c.ACL.Grants {
			who := g.ID
			switch {
			case g.URI != "":
				who = g.URI
			case g.Email != "":
				who = g.Email
			case g.DisplayName != "":
				who = g.DisplayName
			}
			v.Grants = append(v.Grants, who+": "+g.Permission)
		}
	}
	return v, nil
}

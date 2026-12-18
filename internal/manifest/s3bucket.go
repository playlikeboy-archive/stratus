package manifest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"go.yaml.in/yaml/v3"

	"github.com/stratus-emulator/stratus/internal/s3"
)

// BucketCORS is one CORS rule of a bucket.
type BucketCORS struct {
	ID             string   `yaml:"id"`
	AllowedOrigins []string `yaml:"allowedOrigins"`
	AllowedMethods []string `yaml:"allowedMethods"`
	AllowedHeaders []string `yaml:"allowedHeaders"`
	ExposeHeaders  []string `yaml:"exposeHeaders"`
	MaxAgeSeconds  int      `yaml:"maxAgeSeconds"`
}

// BucketPolicy is a bucket policy, written as a JSON string or as a YAML
// mapping of the same document.
type BucketPolicy string

func (p *BucketPolicy) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		var s string
		if err := node.Decode(&s); err != nil {
			return err
		}
		*p = BucketPolicy(s)
		return nil
	}
	var doc any
	if err := node.Decode(&doc); err != nil {
		return err
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("the policy cannot be written as JSON: %w", err)
	}
	*p = BucketPolicy(encoded)
	return nil
}

// validateBucketConfig checks the CORS rules and the policy of a bucket.
func (m Manifest) validateBucketConfig() error {
	for _, b := range m.S3.Buckets {
		if b.Policy != "" && b.PolicyFile != "" {
			return fmt.Errorf("s3.buckets: %q sets both policy and policyFile", b.Name)
		}
		for _, r := range b.CORS {
			if len(r.AllowedOrigins) == 0 || len(r.AllowedMethods) == 0 {
				return fmt.Errorf("s3.buckets: %q has a cors rule without allowedOrigins or allowedMethods", b.Name)
			}
		}
		if len(b.CORS) > 0 {
			if err := s3.ValidateCORS(b.corsRules()); err != nil {
				return fmt.Errorf("s3.buckets: %q cors: %w", b.Name, err)
			}
		}
		if b.Policy != "" {
			if err := s3.ValidatePolicy(string(b.Policy)); err != nil {
				return fmt.Errorf("s3.buckets: %q policy: %w", b.Name, err)
			}
		}
	}
	return nil
}

// readPolicyFiles loads the bucket policies kept in files, which are named
// relative to dir.
func (m Manifest) readPolicyFiles(dir string) error {
	for i, b := range m.S3.Buckets {
		if b.PolicyFile == "" {
			continue
		}
		file := b.PolicyFile
		if !filepath.IsAbs(file) {
			file = filepath.Join(dir, file)
		}
		data, err := os.ReadFile(file) //nolint:gosec // the operator names the file
		if err != nil {
			return fmt.Errorf("bucket %q: %w", b.Name, err)
		}
		data = bytes.TrimSpace(data)
		if err := s3.ValidatePolicy(string(data)); err != nil {
			return fmt.Errorf("bucket %q policyFile: %w", b.Name, err)
		}
		m.S3.Buckets[i].Policy = BucketPolicy(data)
	}
	return nil
}

func (b Bucket) corsRules() []s3.CORSRule {
	rules := make([]s3.CORSRule, 0, len(b.CORS))
	for _, r := range b.CORS {
		rules = append(rules, s3.CORSRule{ID: r.ID, AllowedOrigins: slices.Clone(r.AllowedOrigins),
			AllowedMethods: slices.Clone(r.AllowedMethods), AllowedHeaders: slices.Clone(r.AllowedHeaders),
			ExposeHeaders: slices.Clone(r.ExposeHeaders), MaxAgeSeconds: r.MaxAgeSeconds})
	}
	return rules
}

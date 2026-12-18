package iam

import (
	"encoding/base64"
	"net/url"
	"slices"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsquery"
)

// The shapes of IAM's responses, as the query protocol writes them.

type xmlTag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

type xmlBoundary struct {
	PermissionsBoundaryType string `xml:"PermissionsBoundaryType"`
	PermissionsBoundaryArn  string `xml:"PermissionsBoundaryArn"`
}

type xmlUser struct {
	Path                string                 `xml:"Path"`
	UserName            string                 `xml:"UserName"`
	UserID              string                 `xml:"UserId"`
	Arn                 string                 `xml:"Arn"`
	CreateDate          string                 `xml:"CreateDate"`
	PermissionsBoundary *xmlBoundary           `xml:"PermissionsBoundary,omitempty"`
	Tags                *awsquery.List[xmlTag] `xml:"Tags,omitempty"`
}

type xmlGroup struct {
	Path       string `xml:"Path"`
	GroupName  string `xml:"GroupName"`
	GroupID    string `xml:"GroupId"`
	Arn        string `xml:"Arn"`
	CreateDate string `xml:"CreateDate"`
}

type xmlRoleLastUsed struct{}

type xmlRole struct {
	Path                     string                 `xml:"Path"`
	RoleName                 string                 `xml:"RoleName"`
	RoleID                   string                 `xml:"RoleId"`
	Arn                      string                 `xml:"Arn"`
	CreateDate               string                 `xml:"CreateDate"`
	AssumeRolePolicyDocument string                 `xml:"AssumeRolePolicyDocument,omitempty"`
	Description              string                 `xml:"Description,omitempty"`
	MaxSessionDuration       int                    `xml:"MaxSessionDuration,omitempty"`
	PermissionsBoundary      *xmlBoundary           `xml:"PermissionsBoundary,omitempty"`
	Tags                     *awsquery.List[xmlTag] `xml:"Tags,omitempty"`
	RoleLastUsed             *xmlRoleLastUsed       `xml:"RoleLastUsed,omitempty"`
}

type xmlPolicy struct {
	PolicyName                    string                 `xml:"PolicyName"`
	PolicyID                      string                 `xml:"PolicyId"`
	Arn                           string                 `xml:"Arn"`
	Path                          string                 `xml:"Path"`
	DefaultVersionID              string                 `xml:"DefaultVersionId"`
	AttachmentCount               int                    `xml:"AttachmentCount"`
	PermissionsBoundaryUsageCount int                    `xml:"PermissionsBoundaryUsageCount"`
	IsAttachable                  bool                   `xml:"IsAttachable"`
	Description                   string                 `xml:"Description,omitempty"`
	CreateDate                    string                 `xml:"CreateDate"`
	UpdateDate                    string                 `xml:"UpdateDate"`
	Tags                          *awsquery.List[xmlTag] `xml:"Tags,omitempty"`
}

type xmlPolicyVersion struct {
	Document         string `xml:"Document,omitempty"`
	VersionID        string `xml:"VersionId"`
	IsDefaultVersion bool   `xml:"IsDefaultVersion"`
	CreateDate       string `xml:"CreateDate"`
}

type xmlAttachedPolicy struct {
	PolicyName string `xml:"PolicyName"`
	PolicyArn  string `xml:"PolicyArn"`
}

type xmlInstanceProfile struct {
	Path                string                 `xml:"Path"`
	InstanceProfileName string                 `xml:"InstanceProfileName"`
	InstanceProfileID   string                 `xml:"InstanceProfileId"`
	Arn                 string                 `xml:"Arn"`
	CreateDate          string                 `xml:"CreateDate"`
	Roles               awsquery.List[xmlRole] `xml:"Roles"`
	Tags                *awsquery.List[xmlTag] `xml:"Tags,omitempty"`
}

type xmlAccessKey struct {
	UserName        string `xml:"UserName"`
	AccessKeyID     string `xml:"AccessKeyId"`
	Status          string `xml:"Status"`
	SecretAccessKey string `xml:"SecretAccessKey,omitempty"`
	CreateDate      string `xml:"CreateDate"`
}

// page is the pagination of a list response.
type page struct {
	IsTruncated bool   `xml:"IsTruncated"`
	Marker      string `xml:"Marker,omitempty"`
}

func tagsXML(tags []tag) *awsquery.List[xmlTag] {
	if len(tags) == 0 {
		return nil
	}
	out := make([]xmlTag, len(tags))
	for i, t := range tags {
		out[i] = xmlTag(t)
	}
	l := awsquery.Members(out)
	return &l
}

func allTagsXML(tags []tag) awsquery.List[xmlTag] {
	out := make([]xmlTag, len(tags))
	for i, t := range tags {
		out[i] = xmlTag(t)
	}
	return awsquery.Members(out)
}

func boundaryXML(arn string) *xmlBoundary {
	if arn == "" {
		return nil
	}
	return &xmlBoundary{PermissionsBoundaryType: "PermissionsBoundaryPolicy", PermissionsBoundaryArn: arn}
}

// encodeDocument encodes a policy document as IAM returns it: URL-encoded.
func encodeDocument(document string) string {
	return strings.ReplaceAll(url.QueryEscape(document), "+", "%20")
}

const (
	defaultMaxItems = 100
	maxMaxItems     = 1000
)

// paginate returns the page of items, sorted by keyOf, that the request's
// Marker and MaxItems ask for. A marker is the key of the first item of the
// next page, so a page stays right when items before it are deleted.
func paginate[T any](q *awsquery.Request, items []T, keyOf func(T) string) ([]T, page, error) {
	maxItems, ok, err := q.Int("MaxItems")
	if err != nil {
		return nil, page{}, err
	}
	if !ok {
		maxItems = defaultMaxItems
	}
	if maxItems < 1 || maxItems > maxMaxItems {
		return nil, page{}, errValidation("1 validation error detected: Value '" + q.String("MaxItems") +
			"' at 'maxItems' failed to satisfy constraint: Member must have value between 1 and 1000")
	}
	slices.SortFunc(items, func(a, b T) int { return strings.Compare(keyOf(a), keyOf(b)) })
	start := 0
	if m := q.String("Marker"); m != "" {
		raw, err := base64.RawURLEncoding.DecodeString(m)
		if err != nil {
			return nil, page{}, errInvalidInput("Invalid Marker.")
		}
		from := string(raw)
		start, _ = slices.BinarySearchFunc(items, from, func(item T, k string) int { return strings.Compare(keyOf(item), k) })
	}
	items = items[start:]
	if len(items) <= maxItems {
		return items, page{}, nil
	}
	next := base64.RawURLEncoding.EncodeToString([]byte(keyOf(items[maxItems])))
	return items[:maxItems], page{IsTruncated: true, Marker: next}, nil
}

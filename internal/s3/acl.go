package s3

import (
	"encoding/xml"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

// ACLs are stored and returned, never evaluated: an ACL allows nothing and
// denies nothing, with or without IAM enforcement.

const (
	granteeUser  = "CanonicalUser"
	granteeGroup = "Group"
	granteeEmail = "AmazonCustomerByEmail"

	groupAllUsers  = "http://acs.amazonaws.com/groups/global/AllUsers"
	groupAuthUsers = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers"
	groupLogDeliv  = "http://acs.amazonaws.com/groups/s3/LogDelivery"
)

type aclGrant struct {
	Type        string `json:"type"`
	ID          string `json:"id,omitempty"`
	DisplayName string `json:"displayName,omitempty"`
	URI         string `json:"uri,omitempty"`
	Email       string `json:"email,omitempty"`
	Permission  string `json:"permission"`
}

type aclPolicy struct {
	OwnerID   string     `json:"ownerId"`
	OwnerName string     `json:"ownerName,omitempty"`
	Grants    []aclGrant `json:"grants"`
}

var aclPermissions = []string{"FULL_CONTROL", "READ", "WRITE", "READ_ACP", "WRITE_ACP"}

func (s *Service) ownerGrant(permission string) aclGrant {
	o := s.owner()
	return aclGrant{Type: granteeUser, ID: o.ID, DisplayName: o.DisplayName, Permission: permission}
}

// defaultACL is what a bucket or object has until an ACL is put: the owner
// with FULL_CONTROL.
func (s *Service) defaultACL() *aclPolicy {
	o := s.owner()
	return &aclPolicy{OwnerID: o.ID, OwnerName: o.DisplayName, Grants: []aclGrant{s.ownerGrant("FULL_CONTROL")}}
}

// cannedACL builds the ACL a canned x-amz-acl value stands for.
func (s *Service) cannedACL(name string) (*aclPolicy, error) {
	p := s.defaultACL()
	group := func(uri string, permissions ...string) {
		for _, perm := range permissions {
			p.Grants = append(p.Grants, aclGrant{Type: granteeGroup, URI: uri, Permission: perm})
		}
	}
	switch name {
	case "private", "bucket-owner-read", "bucket-owner-full-control", "aws-exec-read":
		// The owner of the object is the owner of the bucket here.
	case "public-read":
		group(groupAllUsers, "READ")
	case "public-read-write":
		group(groupAllUsers, "READ", "WRITE")
	case "authenticated-read":
		group(groupAuthUsers, "READ")
	case "log-delivery-write":
		group(groupLogDeliv, "WRITE", "READ_ACP")
	default:
		return nil, errInvalidArgument("Invalid canned ACL: " + name)
	}
	return p, nil
}

var grantHeaders = map[string]string{
	"x-amz-grant-read": "READ", "x-amz-grant-write": "WRITE", "x-amz-grant-read-acp": "READ_ACP",
	"x-amz-grant-write-acp": "WRITE_ACP", "x-amz-grant-full-control": "FULL_CONTROL",
}

var grantPair = regexp.MustCompile(`\s*(id|uri|emailAddress)\s*=\s*"?([^",]*)"?\s*(?:,|$)`)

// aclFromHeaders reads a canned ACL or the x-amz-grant-* headers; the first
// result is nil when the request carries neither.
func (s *Service) aclFromHeaders(h http.Header) (*aclPolicy, error) {
	canned := h.Get("x-amz-acl")
	var grantsGiven bool
	for name := range grantHeaders {
		if h.Get(name) != "" {
			grantsGiven = true
		}
	}
	switch {
	case canned != "" && grantsGiven:
		return nil, errInvalidRequest("Specifying both Canned ACLs and Header Grants is not allowed")
	case canned != "":
		return s.cannedACL(canned)
	case !grantsGiven:
		return nil, nil
	}
	p := s.defaultACLWithoutGrants()
	for _, name := range slices.Sorted(maps.Keys(grantHeaders)) {
		value := h.Get(name)
		if value == "" {
			continue
		}
		for _, m := range grantPair.FindAllStringSubmatch(value, -1) {
			g := aclGrant{Permission: grantHeaders[name]}
			switch m[1] {
			case "id":
				g.Type, g.ID = granteeUser, m[2]
			case "uri":
				g.Type, g.URI = granteeGroup, m[2]
			default:
				g.Type, g.Email = granteeEmail, m[2]
			}
			p.Grants = append(p.Grants, g)
		}
	}
	return p, nil
}

func (s *Service) defaultACLWithoutGrants() *aclPolicy {
	p := s.defaultACL()
	p.Grants = nil
	return p
}

type aclRequestXML struct {
	XMLName xml.Name `xml:"AccessControlPolicy"`
	Owner   *struct {
		ID          string `xml:"ID"`
		DisplayName string `xml:"DisplayName"`
	} `xml:"Owner"`
	Grants []struct {
		Grantee struct {
			Type        string `xml:"type,attr"`
			ID          string `xml:"ID"`
			DisplayName string `xml:"DisplayName"`
			URI         string `xml:"URI"`
			Email       string `xml:"EmailAddress"`
		} `xml:"Grantee"`
		Permission string `xml:"Permission"`
	} `xml:"AccessControlList>Grant"`
}

func errMalformedACL() error {
	return s3Error(http.StatusBadRequest, "MalformedACLError",
		"The XML you provided was not well-formed or did not validate against our published schema")
}

func (s *Service) aclFromBody(data []byte) (*aclPolicy, error) {
	var doc aclRequestXML
	if err := xml.Unmarshal(data, &doc); err != nil {
		return nil, errMalformedACL()
	}
	o := s.owner()
	p := &aclPolicy{OwnerID: o.ID, OwnerName: o.DisplayName}
	if doc.Owner != nil && doc.Owner.ID != "" {
		p.OwnerID, p.OwnerName = doc.Owner.ID, doc.Owner.DisplayName
	}
	for _, g := range doc.Grants {
		grant := aclGrant{Type: g.Grantee.Type, ID: g.Grantee.ID, DisplayName: g.Grantee.DisplayName,
			URI: g.Grantee.URI, Email: g.Grantee.Email, Permission: g.Permission}
		valid := slices.Contains(aclPermissions, grant.Permission) &&
			(grant.Type == granteeUser && grant.ID != "" || grant.Type == granteeGroup && grant.URI != "" ||
				grant.Type == granteeEmail && grant.Email != "")
		if !valid {
			return nil, errMalformedACL()
		}
		p.Grants = append(p.Grants, grant)
	}
	return p, nil
}

// aclFromRequest reads the ACL a PutBucketAcl or PutObjectAcl carries: in
// the body, as a canned ACL or as grant headers.
func (s *Service) aclFromRequest(r *http.Request) (*aclPolicy, error) {
	p, err := readPayload(r, maxXMLBody)
	if err != nil {
		return nil, err
	}
	fromHeaders, err := s.aclFromHeaders(r.Header)
	if err != nil {
		return nil, err
	}
	hasBody := len(strings.TrimSpace(string(p.data))) > 0
	switch {
	case hasBody && fromHeaders != nil:
		return nil, errInvalidRequest("Specifying both header ACL and body ACL is not allowed")
	case hasBody:
		return s.aclFromBody(p.data)
	case fromHeaders != nil:
		return fromHeaders, nil
	}
	return nil, s3Error(http.StatusBadRequest, "MissingSecurityHeader", "Your request was missing a required header")
}

func (p *aclPolicy) clone() *aclPolicy {
	if p == nil {
		return nil
	}
	c := *p
	c.Grants = slices.Clone(p.Grants)
	return &c
}

func escapeXML(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// writeACL answers GetBucketAcl and GetObjectAcl.
func writeACL(w http.ResponseWriter, p *aclPolicy) {
	var b strings.Builder
	b.WriteString(`<AccessControlPolicy xmlns="` + s3Namespace + `"><Owner><ID>` + escapeXML(p.OwnerID) + `</ID>`)
	if p.OwnerName != "" {
		b.WriteString("<DisplayName>" + escapeXML(p.OwnerName) + "</DisplayName>")
	}
	b.WriteString("</Owner><AccessControlList>")
	for _, g := range p.Grants {
		b.WriteString(`<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="` + escapeXML(g.Type) + `">`)
		switch g.Type {
		case granteeUser:
			b.WriteString("<ID>" + escapeXML(g.ID) + "</ID>")
			if g.DisplayName != "" {
				b.WriteString("<DisplayName>" + escapeXML(g.DisplayName) + "</DisplayName>")
			}
		case granteeGroup:
			b.WriteString("<URI>" + escapeXML(g.URI) + "</URI>")
		default:
			b.WriteString("<EmailAddress>" + escapeXML(g.Email) + "</EmailAddress>")
		}
		b.WriteString("</Grantee><Permission>" + escapeXML(g.Permission) + "</Permission></Grant>")
	}
	b.WriteString("</AccessControlList></AccessControlPolicy>")
	writeRawXML(w, b.String())
}

func (s *Service) putBucketAcl(w http.ResponseWriter, r *http.Request, name string) error {
	p, err := s.aclFromRequest(r)
	if err != nil {
		return err
	}
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.ACL = p; return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) getBucketAcl(w http.ResponseWriter, name string) error {
	p, err := withBucket(s, name, func(b *bucket) *aclPolicy { return b.cfg.ACL.clone() })
	if err != nil {
		return err
	}
	if p == nil {
		p = s.defaultACL()
	}
	writeACL(w, p)
	return nil
}

func (s *Service) putObjectAcl(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) error {
	p, err := s.aclFromRequest(r)
	if err != nil {
		return err
	}
	var target *object
	if err := s.updateBucket(bucketName, func(b *bucket) error {
		o, err := resolveTagTarget(b, key, q.Get("versionId"))
		if err != nil {
			return err
		}
		o.stateForWrite().ACL = p
		target = o
		return nil
	}); err != nil {
		return err
	}
	setVersionHeader(w.Header(), target)
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) getObjectAcl(w http.ResponseWriter, bucketName, key string, q url.Values) error {
	s.mu.RLock()
	b, err := s.bucketOf(bucketName)
	var target *object
	var p *aclPolicy
	if err == nil {
		target, err = resolveTagTarget(b, key, q.Get("versionId"))
	}
	if err == nil && target.state != nil {
		p = target.state.ACL.clone()
	}
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	if p == nil {
		p = s.defaultACL()
	}
	setVersionHeader(w.Header(), target)
	writeACL(w, p)
	return nil
}

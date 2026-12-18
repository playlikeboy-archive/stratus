package s3

import (
	"encoding/xml"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// CORSRule is one rule of a bucket's CORS configuration. A request that
// carries an Origin is answered with the Access-Control-* headers of the
// first rule whose origin, method and, for a preflight, headers match.
type CORSRule struct {
	ID             string   `json:"id,omitempty"`
	AllowedMethods []string `json:"allowedMethods"`
	AllowedOrigins []string `json:"allowedOrigins"`
	AllowedHeaders []string `json:"allowedHeaders,omitempty"`
	ExposeHeaders  []string `json:"exposeHeaders,omitempty"`
	MaxAgeSeconds  int      `json:"maxAgeSeconds,omitempty"`
}

const maxCORSRules = 100

var corsMethods = []string{"GET", "PUT", "POST", "DELETE", "HEAD"}

type corsConfigurationXML struct {
	XMLName xml.Name      `xml:"CORSConfiguration"`
	Rules   []corsRuleXML `xml:"CORSRule"`
}

type corsRuleXML struct {
	ID             string   `xml:"ID,omitempty"`
	AllowedHeaders []string `xml:"AllowedHeader"`
	AllowedMethods []string `xml:"AllowedMethod"`
	AllowedOrigins []string `xml:"AllowedOrigin"`
	ExposeHeaders  []string `xml:"ExposeHeader"`
	MaxAgeSeconds  *int     `xml:"MaxAgeSeconds"`
}

// validateCORS checks rules as PutBucketCors does.
func validateCORS(rules []CORSRule) error {
	if len(rules) > maxCORSRules {
		return errInvalidRequest("The CORS configuration can have at most 100 rules.")
	}
	for _, r := range rules {
		if len(r.AllowedMethods) == 0 || len(r.AllowedOrigins) == 0 {
			return errMalformedXML()
		}
		for _, m := range r.AllowedMethods {
			if !slices.Contains(corsMethods, m) {
				return errInvalidRequest("Found unsupported HTTP method in CORS config. Unsupported method is " + m)
			}
		}
		for _, o := range r.AllowedOrigins {
			if strings.Count(o, "*") > 1 {
				return errInvalidRequest(`AllowedOrigin "` + o + `" can not have more than one wildcard.`)
			}
		}
		for _, h := range r.AllowedHeaders {
			if strings.Count(h, "*") > 1 {
				return errInvalidRequest(`AllowedHeader "` + h + `" can not have more than one wildcard.`)
			}
		}
		if r.MaxAgeSeconds < 0 {
			return errInvalidArgument("MaxAgeSeconds must not be negative.")
		}
	}
	return nil
}

func corsFromXML(doc corsConfigurationXML) []CORSRule {
	rules := make([]CORSRule, 0, len(doc.Rules))
	for _, r := range doc.Rules {
		rule := CORSRule{ID: r.ID, AllowedMethods: r.AllowedMethods, AllowedOrigins: r.AllowedOrigins,
			AllowedHeaders: r.AllowedHeaders, ExposeHeaders: r.ExposeHeaders}
		if r.MaxAgeSeconds != nil {
			rule.MaxAgeSeconds = *r.MaxAgeSeconds
		}
		rules = append(rules, rule)
	}
	return rules
}

func corsToXML(rules []CORSRule) corsConfigurationXML {
	doc := corsConfigurationXML{XMLName: xmlName("CORSConfiguration")}
	for _, r := range rules {
		x := corsRuleXML{ID: r.ID, AllowedHeaders: r.AllowedHeaders, AllowedMethods: r.AllowedMethods,
			AllowedOrigins: r.AllowedOrigins, ExposeHeaders: r.ExposeHeaders}
		if r.MaxAgeSeconds > 0 {
			age := r.MaxAgeSeconds
			x.MaxAgeSeconds = &age
		}
		doc.Rules = append(doc.Rules, x)
	}
	return doc
}

func (s *Service) putBucketCors(w http.ResponseWriter, r *http.Request, name string) error {
	var doc corsConfigurationXML
	if err := readXML(r, &doc); err != nil {
		return err
	}
	rules := corsFromXML(doc)
	if len(rules) == 0 {
		return errMalformedXML()
	}
	if err := validateCORS(rules); err != nil {
		return err
	}
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.CORS = rules; return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Service) getBucketCors(w http.ResponseWriter, name string) error {
	rules, err := withBucket(s, name, func(b *bucket) []CORSRule { return slices.Clone(b.cfg.CORS) })
	if err != nil {
		return err
	}
	if len(rules) == 0 {
		return errNoSuchCORS()
	}
	writeXML(w, corsToXML(rules))
	return nil
}

func (s *Service) deleteBucketCors(w http.ResponseWriter, name string) error {
	if err := s.updateBucket(name, func(b *bucket) error { b.cfg.CORS = nil; return nil }); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// wildcardMatch matches s against a pattern with at most one "*".
func wildcardMatch(pattern, s string) bool {
	prefix, suffix, wild := strings.Cut(pattern, "*")
	if !wild {
		return pattern == s
	}
	return len(s) >= len(prefix)+len(suffix) && strings.HasPrefix(s, prefix) && strings.HasSuffix(s, suffix)
}

func (r CORSRule) allowsOrigin(origin string) bool {
	return slices.ContainsFunc(r.AllowedOrigins, func(p string) bool { return wildcardMatch(p, origin) })
}

func (r CORSRule) allowsMethod(method string) bool { return slices.Contains(r.AllowedMethods, method) }

// allowsHeaders tells whether every header of a comma-separated
// Access-Control-Request-Headers list is allowed, ignoring case.
func (r CORSRule) allowsHeaders(requested string) bool {
	for _, h := range strings.Split(requested, ",") {
		h = strings.ToLower(strings.TrimSpace(h))
		if h == "" {
			continue
		}
		if !slices.ContainsFunc(r.AllowedHeaders, func(p string) bool { return wildcardMatch(strings.ToLower(p), h) }) {
			return false
		}
	}
	return true
}

// matchCORS returns the first rule that allows the origin and method (and
// the headers, when requestHeaders is set), or nil.
func matchCORS(rules []CORSRule, origin, method, requestHeaders string) *CORSRule {
	for i := range rules {
		r := &rules[i]
		if r.allowsOrigin(origin) && r.allowsMethod(method) && (requestHeaders == "" || r.allowsHeaders(requestHeaders)) {
			return r
		}
	}
	return nil
}

func errCORSForbidden(message string) error {
	return s3Error(http.StatusForbidden, "AccessForbidden", "CORSResponse: "+message)
}

// handleCORS answers a preflight (OPTIONS) request from the bucket's rules,
// and returns true. For any other request carrying an Origin it adds the
// matching rule's headers to the response, so that errors carry them too,
// and returns false.
func (s *Service) handleCORS(w http.ResponseWriter, r *http.Request) bool {
	preflight := r.Method == http.MethodOptions
	origin := r.Header.Get("Origin")
	if origin == "" && !preflight {
		return false
	}
	bucketName, _, err := address(r)
	if err != nil || bucketName == "" {
		return false
	}
	rules, err := withBucket(s, bucketName, func(b *bucket) []CORSRule { return slices.Clone(b.cfg.CORS) })
	if err != nil {
		if preflight {
			writeError(w, r, err)
			return true
		}
		return false
	}
	if !preflight {
		if rule := matchCORS(rules, origin, r.Method, ""); rule != nil {
			setCORSHeaders(w.Header(), rule, origin, "", false)
		}
		return false
	}
	method := r.Header.Get("Access-Control-Request-Method")
	switch {
	case origin == "":
		writeError(w, r, s3Error(http.StatusBadRequest, "BadRequest", "Insufficient information. Origin request header needed."))
	case method == "":
		writeError(w, r, s3Error(http.StatusBadRequest, "BadRequest",
			"Insufficient information. Access-Control-Request-Method header needed."))
	case len(rules) == 0:
		writeError(w, r, errCORSForbidden("CORS is not enabled for this bucket."))
	default:
		requested := r.Header.Get("Access-Control-Request-Headers")
		rule := matchCORS(rules, origin, method, requested)
		if rule == nil {
			writeError(w, r, errCORSForbidden("This CORS request is not allowed. This is usually because the evaluation of "+
				"Origin, request method / Access-Control-Request-Method or Access-Control-Request-Headers are not whitelisted "+
				"by the resource's CORS spec."))
			return true
		}
		setCORSHeaders(w.Header(), rule, origin, requested, true)
		w.WriteHeader(http.StatusOK)
	}
	return true
}

func setCORSHeaders(h http.Header, rule *CORSRule, origin, requestedHeaders string, preflight bool) {
	allow := origin
	if slices.Contains(rule.AllowedOrigins, "*") {
		allow = "*"
	} else {
		h.Set("Access-Control-Allow-Credentials", "true")
	}
	h.Set("Access-Control-Allow-Origin", allow)
	h.Set("Access-Control-Allow-Methods", strings.Join(rule.AllowedMethods, ", "))
	h.Set("Vary", "Origin, Access-Control-Request-Headers, Access-Control-Request-Method")
	if len(rule.ExposeHeaders) > 0 {
		h.Set("Access-Control-Expose-Headers", strings.Join(rule.ExposeHeaders, ", "))
	}
	if !preflight {
		return
	}
	if requestedHeaders != "" {
		h.Set("Access-Control-Allow-Headers", requestedHeaders)
	}
	if rule.MaxAgeSeconds > 0 {
		h.Set("Access-Control-Max-Age", strconv.Itoa(rule.MaxAgeSeconds))
	}
}

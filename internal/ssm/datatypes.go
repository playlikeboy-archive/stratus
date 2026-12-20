package ssm

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/mail"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// dataTypeRule is what Parameter Store accepts for one DataType, from the
// table "Parameter data types" of the Parameter Store user guide
// (parameter-store-data-types.html).
type dataTypeRule struct {
	types        []string // the parameter types it may be used with
	advancedOnly bool     // the parameter has to be in the advanced tier
	valid        func(string) bool
}

var (
	allTypes      = []string{typeString, typeStringList, typeSecureString}
	stringSecure  = []string{typeString, typeSecureString}
	accountID     = regexp.MustCompile(`^[0-9]{12}$`)
	binaryDigits  = regexp.MustCompile(`^[01]+$`)
	integerSyntax = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)
	hostLabel     = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)
)

var dataTypes = map[string]dataTypeRule{
	dataText:         {types: allTypes, valid: func(string) bool { return true }},
	dataImage:        {types: []string{typeString}, valid: imageValue.MatchString},
	dataIntegration:  {types: []string{typeSecureString}, valid: validJSONObject},
	"aws:region":     {types: stringSecure, valid: func(v string) bool { return slices.Contains(regions, v) }},
	"aws:account:id": {types: allTypes, valid: accountID.MatchString},
	"boolean":        {types: stringSecure, valid: validBoolean},
	"integer":        {types: stringSecure, valid: validInteger},
	"float":          {types: stringSecure, valid: validFloat},
	"binary":         {types: stringSecure, valid: binaryDigits.MatchString},
	"hostname":       {types: stringSecure, valid: validHostname},
	"email":          {types: allTypes, valid: validEmail},
	"ipv4-address":   {types: allTypes, valid: validIPv4},
	"ipv6-address":   {types: allTypes, valid: validIPv6},
	"url":            {types: stringSecure, advancedOnly: true, valid: validURL},
	"json":           {types: stringSecure, advancedOnly: true, valid: func(v string) bool { return validJSONDocument(v) }},
	"jsonc":          {types: stringSecure, advancedOnly: true, valid: func(v string) bool { return validJSONDocument(stripJSONComments(v)) }},
}

// regions are the AWS Regions of the aws partition, opt-in ones included
// (global-infrastructure/latest/regions/aws-regions.html), for aws:region.
var regions = []string{
	"af-south-1", "ap-east-1", "ap-east-2", "ap-northeast-1", "ap-northeast-2", "ap-northeast-3",
	"ap-south-1", "ap-south-2", "ap-southeast-1", "ap-southeast-2", "ap-southeast-3", "ap-southeast-4",
	"ap-southeast-5", "ap-southeast-6", "ap-southeast-7", "ca-central-1", "ca-west-1", "eu-central-1",
	"eu-central-2", "eu-north-1", "eu-south-1", "eu-south-2", "eu-west-1", "eu-west-2", "eu-west-3",
	"il-central-1", "me-central-1", "me-south-1", "mx-central-1", "sa-east-1", "us-east-1", "us-east-2",
	"us-west-1", "us-west-2",
}

// checkDataValue checks a value against its data type; a StringList has each
// of its items checked.
func checkDataValue(dataType, typ, value string) error {
	rule := dataTypes[dataType]
	items := []string{value}
	if typ == typeStringList {
		items = strings.Split(value, ",")
	}
	for _, item := range items {
		if !rule.valid(item) {
			if dataType == dataImage {
				return apiError("ParameterPatternMismatchException", "The parameter value is not a valid AMI ID, as the data type "+dataImage+" requires.")
			}
			return errValidation("Parameter value, " + item + ", is not a valid value for the data type " + dataType + ".")
		}
	}
	return nil
}

func validBoolean(v string) bool {
	switch v {
	case "true", "True", "TRUE", "false", "False", "FALSE", "0", "1":
		return true
	}
	return false
}

// validInteger: a signed 32-bit integer with no leading zeros, plus sign or
// decimal point.
func validInteger(v string) bool {
	if !integerSyntax.MatchString(v) {
		return false
	}
	_, err := strconv.ParseInt(v, 10, 32)
	return err == nil
}

// validFloat: a decimal number, possibly with an exponent, that a float64
// holds without overflowing or rounding to zero; not NaN or Infinity.
func validFloat(v string) bool {
	if strings.ContainsAny(v, "xX_pPnNiI") {
		return false
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return false
	}
	if f == 0 {
		// Zero is fine; a non-zero value that underflows to zero is not.
		mantissa, _, _ := strings.Cut(strings.ToLower(v), "e")
		return strings.Trim(mantissa, "+-0.") == ""
	}
	return true
}

// validHostname: dot-separated labels of letters, digits and hyphens (a
// single label is fine), no underscores, and not an IP address.
func validHostname(v string) bool {
	if v == "" || len(v) > 253 {
		return false
	}
	if _, err := netip.ParseAddr(v); err == nil {
		return false
	}
	for _, label := range strings.Split(v, ".") {
		if !hostLabel.MatchString(label) {
			return false
		}
	}
	return true
}

// validEmail: a bare address, without a display name or a quoted local part,
// whose domain is a host name of at least two labels.
func validEmail(v string) bool {
	addr, err := mail.ParseAddress(v)
	if err != nil || addr.Name != "" || addr.Address != v {
		return false
	}
	local, domain, ok := strings.Cut(v, "@")
	if !ok || strings.HasPrefix(local, `"`) || !strings.Contains(domain, ".") {
		return false
	}
	return validHostname(domain)
}

// validIPv4: one dotted-quad address, no CIDR prefix, port or leading zeros.
func validIPv4(v string) bool {
	a, err := netip.ParseAddr(v)
	return err == nil && a.Is4()
}

// validIPv6: one IPv6 address, compressed or not, without a zone or brackets.
func validIPv6(v string) bool {
	a, err := netip.ParseAddr(v)
	return err == nil && a.Is6() && a.Zone() == "" && strings.Contains(v, ":")
}

// validURL: a URL with a scheme and a host, and no password.
func validURL(v string) bool {
	u, err := url.Parse(v)
	if err != nil || u.Scheme == "" || u.Host == "" || u.Hostname() == "" {
		return false
	}
	if u.User != nil {
		if _, has := u.User.Password(); has {
			return false
		}
	}
	return true
}

// validJSONObject is the check for aws:ssm:integration: the integration
// definition is a JSON object. AWS documents no more of its form.
func validJSONObject(v string) bool {
	return validJSONDocument(v) && strings.HasPrefix(strings.TrimSpace(v), "{")
}

const maxJSONDepth = 64

// validJSONDocument: valid JSON whose top level is an object or an array,
// with no duplicate keys and no deeper nesting than 64.
func validJSONDocument(v string) bool {
	if !json.Valid([]byte(v)) {
		return false
	}
	trimmed := strings.TrimSpace(v)
	if !strings.HasPrefix(trimmed, "{") && !strings.HasPrefix(trimmed, "[") {
		return false
	}
	dec := json.NewDecoder(strings.NewReader(v))
	dec.UseNumber()
	return walkJSON(dec, 0) == nil
}

var errBadJSON = errors.New("bad JSON")

// walkJSON reads one value from dec, refusing duplicate keys and nesting
// beyond maxJSONDepth.
func walkJSON(dec *json.Decoder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		if err == io.EOF {
			return errBadJSON
		}
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	if depth+1 > maxJSONDepth {
		return errBadJSON
	}
	switch d {
	case '{':
		seen := map[string]bool{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			k, _ := key.(string)
			if seen[k] {
				return errBadJSON
			}
			seen[k] = true
			if err := walkJSON(dec, depth+1); err != nil {
				return err
			}
		}
	case '[':
		for dec.More() {
			if err := walkJSON(dec, depth+1); err != nil {
				return err
			}
		}
	}
	_, err = dec.Token() // the closing delimiter
	return err
}

// stripJSONComments blanks the // and /* */ comments outside strings, for
// jsonc. An unterminated block comment is kept, so the result is not JSON.
func stripJSONComments(v string) string {
	var b bytes.Buffer
	inString, escaped := false, false
	for i := 0; i < len(v); i++ {
		c := v[i]
		if inString {
			b.WriteByte(c)
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			b.WriteByte(c)
			continue
		}
		if c == '/' && i+1 < len(v) && v[i+1] == '/' {
			for i < len(v) && v[i] != '\n' {
				i++
			}
			b.WriteByte('\n')
			continue
		}
		if c == '/' && i+1 < len(v) && v[i+1] == '*' {
			end := strings.Index(v[i+2:], "*/")
			if end < 0 {
				b.WriteString(v[i:])
				return b.String()
			}
			i += 2 + end + 1
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

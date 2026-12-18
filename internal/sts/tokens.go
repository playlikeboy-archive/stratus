package sts

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // AWS defines NameQualifier with SHA-1
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"strings"
)

// jwtClaims are the claims of a web identity token that STS reports.
type jwtClaims struct {
	Subject  string          `json:"sub"`
	Issuer   string          `json:"iss"`
	Audience json.RawMessage `json:"aud"`
}

// readJWT decodes the claims of a JWT without checking its signature; nil
// when token is not one.
func readJWT(token string) *jwtClaims {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return nil
	}
	var c jwtClaims
	if json.Unmarshal(payload, &c) != nil {
		return nil
	}
	return &c
}

// issuer is the provider as STS names it: the issuer without its scheme.
func (c *jwtClaims) issuer() string {
	iss := strings.TrimPrefix(c.Issuer, "https://")
	return strings.TrimPrefix(iss, "http://")
}

// audience is the token's audience, the first one of a list.
func (c *jwtClaims) audience() string {
	var one string
	if json.Unmarshal(c.Audience, &one) == nil {
		return one
	}
	var many []string
	if json.Unmarshal(c.Audience, &many) == nil && len(many) > 0 {
		return many[0]
	}
	return ""
}

// samlAssertion is what STS reports of a SAML response.
type samlAssertion struct {
	issuer, subject, format, recipient string
	sessionName, sourceIdentity        string
}

const samlAttributePrefix = "https://aws.amazon.com/SAML/Attributes/"

// readSAML decodes a base64 SAML response and reads its issuer, subject,
// recipient and AWS attributes. Its signature is not checked.
func readSAML(encoded string) (samlAssertion, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return samlAssertion{}, errInvalidIdentityToken("The SAML assertion is not valid base64.")
	}
	var a samlAssertion
	dec := xml.NewDecoder(bytes.NewReader(raw))
	var path []string
	attribute := ""
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return samlAssertion{}, errInvalidIdentityToken("The SAML assertion is not valid XML.")
		}
		switch t := tok.(type) {
		case xml.StartElement:
			path = append(path, t.Name.Local)
			switch t.Name.Local {
			case "Attribute":
				attribute = attr(t, "Name")
			case "NameID":
				a.format = attr(t, "Format")
			case "SubjectConfirmationData":
				if a.recipient == "" {
					a.recipient = attr(t, "Recipient")
				}
			}
		case xml.EndElement:
			if len(path) > 0 {
				path = path[:len(path)-1]
			}
			if t.Name.Local == "Attribute" {
				attribute = ""
			}
		case xml.CharData:
			text := strings.TrimSpace(string(t))
			if text == "" || len(path) == 0 {
				continue
			}
			switch path[len(path)-1] {
			case "Issuer":
				if a.issuer == "" {
					a.issuer = text
				}
			case "NameID":
				a.subject = text
			case "AttributeValue":
				switch attribute {
				case samlAttributePrefix + "RoleSessionName":
					a.sessionName = text
				case samlAttributePrefix + "SourceIdentity":
					a.sourceIdentity = text
				}
			}
		}
	}
	return a, nil
}

func attr(e xml.StartElement, name string) string {
	for _, a := range e.Attr {
		if a.Name.Local == name {
			return a.Value
		}
	}
	return ""
}

// subjectType is the NameID format, shortened for the two AWS names.
func (a samlAssertion) subjectType() string {
	switch a.format {
	case "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent":
		return "persistent"
	case "urn:oasis:names:tc:SAML:2.0:nameid-format:transient":
		return "transient"
	}
	return a.format
}

// nameQualifier is BASE64(SHA1(issuer + account + "/" + provider name)), as
// AWS documents it.
func nameQualifier(issuer, account, providerARN string) string {
	name := providerARN[strings.LastIndex(providerARN, "/")+1:]
	sum := sha1.Sum([]byte(issuer + account + "/" + name)) //nolint:gosec // see above
	return base64.StdEncoding.EncodeToString(sum[:])
}

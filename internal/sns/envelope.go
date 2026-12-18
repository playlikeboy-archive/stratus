package sns

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1" //nolint:gosec // SignatureVersion 1 is SHA1withRSA, as SNS signs
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	timestampFormat = "2006-01-02T15:04:05.000Z"
	certFile        = "SimpleNotificationService-stratus.pem"
)

// Delivery is one message for one subscription: what a protocol registered
// with RegisterProtocol is called with.
type Delivery struct {
	// Type is "Notification".
	Type            string
	TopicARN        string
	SubscriptionARN string
	Protocol        string
	Endpoint        string
	MessageID       string
	Subject         string // empty: none
	// Message is the message for this protocol: with MessageStructure "json",
	// the protocol's own one or the default.
	Message    string
	Attributes map[string]MessageAttribute
	Timestamp  time.Time
	// GroupID, DeduplicationID and SequenceNumber are set for a FIFO topic;
	// GroupID also when a publisher to a standard topic gave one.
	GroupID         string
	DeduplicationID string
	SequenceNumber  string
	// Raw is the subscription's RawMessageDelivery.
	Raw bool
	// Body is what SNS sends to the endpoint: Message when Raw, else the JSON
	// envelope.
	Body string

	SignatureVersion string
	SigningCertURL   string
	UnsubscribeURL   string
}

// render is the body SNS sends for the delivery.
func (d Delivery) render() string {
	if d.Raw {
		return d.Message
	}
	return d.Envelope()
}

// Envelope is the JSON document SNS wraps a message in for a queue or an
// HTTP endpoint, field for field, signed with the emulator's certificate.
func (d Delivery) Envelope() string {
	fields := []field{{"Type", d.Type}, {"MessageId", d.MessageID}}
	if d.SequenceNumber != "" {
		fields = append(fields, field{"SequenceNumber", d.SequenceNumber})
	}
	fields = append(fields, field{"TopicArn", d.TopicARN})
	if d.Subject != "" {
		fields = append(fields, field{"Subject", d.Subject})
	}
	fields = append(fields,
		field{"Message", d.Message},
		field{"Timestamp", d.Timestamp.UTC().Format(timestampFormat)},
		field{"SignatureVersion", d.SignatureVersion},
		field{"Signature", d.signature()},
		field{"SigningCertURL", d.SigningCertURL},
		field{"UnsubscribeURL", d.UnsubscribeURL},
	)
	return envelopeJSON(fields, d.Attributes)
}

// signature signs the notification's fields the way SNS does, so that a
// client that checks signatures can check it against SigningCertURL.
func (d Delivery) signature() string {
	var b strings.Builder
	write := func(name, value string) { b.WriteString(name + "\n" + value + "\n") }
	write("Message", d.Message)
	write("MessageId", d.MessageID)
	if d.Subject != "" {
		write("Subject", d.Subject)
	}
	write("Timestamp", d.Timestamp.UTC().Format(timestampFormat))
	write("TopicArn", d.TopicARN)
	write("Type", d.Type)
	return sign(d.SignatureVersion, b.String())
}

// LambdaEvent is the event Lambda receives for the delivery: one record of
// source aws:sns. It is here for a Lambda emulation that registers the
// "lambda" protocol.
func (d Delivery) LambdaEvent() []byte {
	attrs := map[string]map[string]string{}
	for name, a := range d.Attributes {
		t, v := attributeTypeValue(a)
		attrs[name] = map[string]string{"Type": t, "Value": v}
	}
	var subject any
	if d.Subject != "" {
		subject = d.Subject
	}
	event := map[string]any{"Records": []any{map[string]any{
		"EventSource":          "aws:sns",
		"EventVersion":         "1.0",
		"EventSubscriptionArn": d.SubscriptionARN,
		"Sns": map[string]any{
			"Type":              d.Type,
			"MessageId":         d.MessageID,
			"TopicArn":          d.TopicARN,
			"Subject":           subject,
			"Message":           d.Message,
			"Timestamp":         d.Timestamp.UTC().Format(timestampFormat),
			"SignatureVersion":  d.SignatureVersion,
			"Signature":         d.signature(),
			"SigningCertUrl":    d.SigningCertURL,
			"UnsubscribeUrl":    d.UnsubscribeURL,
			"MessageAttributes": attrs,
		},
	}}}
	out, _ := json.Marshal(event) // plain maps always marshal
	return out
}

type field struct{ name, value string }

// envelopeJSON writes the fields the way SNS does: one per line, with a
// space on each side of the colon, and the message attributes last.
func envelopeJSON(fields []field, attrs map[string]MessageAttribute) string {
	var b strings.Builder
	b.WriteString("{\n")
	for i, f := range fields {
		b.WriteString("  " + jsonString(f.name) + " : " + jsonString(f.value))
		if i < len(fields)-1 || len(attrs) > 0 {
			b.WriteString(",")
		}
		b.WriteString("\n")
	}
	if len(attrs) > 0 {
		b.WriteString(`  "MessageAttributes" : {` + "\n")
		names := make([]string, 0, len(attrs))
		for name := range attrs {
			names = append(names, name)
		}
		slices.Sort(names)
		for i, name := range names {
			t, v := attributeTypeValue(attrs[name])
			b.WriteString("    " + jsonString(name) + ` : {"Type":` + jsonString(t) + `,"Value":` + jsonString(v) + "}")
			if i < len(names)-1 {
				b.WriteString(",")
			}
			b.WriteString("\n")
		}
		b.WriteString("  }\n")
	}
	b.WriteString("}")
	return b.String()
}

// attributeTypeValue is an attribute as the envelope shows it: a binary
// value in base64.
func attributeTypeValue(a MessageAttribute) (string, string) {
	if strings.HasPrefix(a.DataType, "Binary") {
		return a.DataType, base64.StdEncoding.EncodeToString(a.BinaryValue)
	}
	if a.StringValue == nil {
		return a.DataType, ""
	}
	return a.DataType, *a.StringValue
}

// jsonString encodes a string without escaping <, > and &, as SNS does not.
func jsonString(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s) // a string always encodes
	return strings.TrimSuffix(buf.String(), "\n")
}

// controlURL is a URL of the emulator's ControlPath that runs an action.
func controlURL(baseURL, action string, pairs ...string) string {
	q := url.Values{"Action": {action}}
	for i := 0; i+1 < len(pairs); i += 2 {
		q.Set(pairs[i], pairs[i+1])
	}
	return base(baseURL) + ControlPath + "?" + q.Encode()
}

func certURL(baseURL string) string { return base(baseURL) + ControlPath + certFile }

func base(baseURL string) string {
	if baseURL == "" {
		return DefaultBaseURL
	}
	return strings.TrimSuffix(baseURL, "/")
}

// The signing key is made once per process, when first needed: generating
// an RSA key takes long enough to matter to a start in milliseconds.
var signer struct {
	once sync.Once
	key  *rsa.PrivateKey
	cert []byte // PEM
}

func signingKey() (*rsa.PrivateKey, []byte) {
	signer.once.Do(func() {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			panic("sns: generating the signing key: " + err.Error())
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(1),
			Subject:      pkix.Name{CommonName: "sns.amazonaws.com", Organization: []string{"stratus"}},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().AddDate(10, 0, 0),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
		if err != nil {
			panic("sns: creating the signing certificate: " + err.Error())
		}
		signer.key = key
		signer.cert = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	})
	return signer.key, signer.cert
}

// sign signs text as SNS does: SignatureVersion 1 is SHA1withRSA, 2 is
// SHA256withRSA; the signature is in base64.
func sign(version, text string) string {
	key, _ := signingKey()
	hash, digest := crypto.SHA1, sha1Sum(text)
	if version == "2" {
		sum := sha256.Sum256([]byte(text))
		hash, digest = crypto.SHA256, sum[:]
	}
	sig, err := rsa.SignPKCS1v15(nil, key, hash, digest)
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(sig)
}

func sha1Sum(text string) []byte {
	sum := sha1.Sum([]byte(text)) //nolint:gosec // see the import
	return sum[:]
}

// SigningCertificate is the PEM certificate whose key signs the messages, as
// served at SigningCertURL.
func SigningCertificate() []byte {
	_, cert := signingKey()
	return cert
}

package sns

import (
	"bytes"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SNS speaks the query protocol: a form with an Action and its members,
// answered in XML.

const (
	xmlNamespace   = "http://sns.amazonaws.com/doc/2010-03-31/"
	xmlContentType = "text/xml"
	// maxRequestBytes holds a batch of messages of the largest topic size,
	// form-encoded.
	maxRequestBytes = 4 * maxTopicMessageBytes
)

// params are the members of a query request.
type params url.Values

func (p params) get(name string) string { return url.Values(p).Get(name) }

func (p params) has(name string) bool { return url.Values(p).Has(name) }

// indexes lists the item numbers of a numbered member: N of "prefix.N" and
// "prefix.N.<field>", in order.
func (p params) indexes(prefix string) []int {
	seen := map[int]bool{}
	for key := range p {
		rest, ok := strings.CutPrefix(key, prefix+".")
		if !ok {
			continue
		}
		number, _, _ := strings.Cut(rest, ".")
		if n, err := strconv.Atoi(number); err == nil && n > 0 {
			seen[n] = true
		}
	}
	out := make([]int, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// stringMap reads a map member: "prefix.entry.N.key" and ".value".
func (p params) stringMap(prefix string) map[string]string {
	out := map[string]string{}
	for _, n := range p.indexes(prefix + ".entry") {
		item := prefix + ".entry." + strconv.Itoa(n) + "."
		out[p.get(item+"key")] = p.get(item + "value")
	}
	return out
}

// list reads a list member: "prefix.member.N".
func (p params) list(prefix string) []string {
	var out []string
	for _, n := range p.indexes(prefix + ".member") {
		out = append(out, p.get(prefix+".member."+strconv.Itoa(n)))
	}
	return out
}

// tags reads the Tags member: "prefix.member.N.Key" and ".Value".
func (p params) tags(prefix string) map[string]string {
	out := map[string]string{}
	for _, n := range p.indexes(prefix + ".member") {
		item := prefix + ".member." + strconv.Itoa(n) + "."
		out[p.get(item+"Key")] = p.get(item + "Value")
	}
	return out
}

// messageAttributes reads a message attribute map: "prefix.entry.N.Name"
// and ".Value.DataType", ".Value.StringValue", ".Value.BinaryValue".
func (p params) messageAttributes(prefix string) (map[string]MessageAttribute, error) {
	indexes := p.indexes(prefix + ".entry")
	if len(indexes) == 0 {
		return nil, nil
	}
	out := map[string]MessageAttribute{}
	for _, n := range indexes {
		item := prefix + ".entry." + strconv.Itoa(n) + "."
		a := MessageAttribute{DataType: p.get(item + "Value.DataType")}
		if p.has(item + "Value.StringValue") {
			v := p.get(item + "Value.StringValue")
			a.StringValue = &v
		}
		if p.has(item + "Value.BinaryValue") {
			b, err := base64.StdEncoding.DecodeString(p.get(item + "Value.BinaryValue"))
			if err != nil {
				return nil, errInvalidParameterValue("The message attribute '" + p.get(item+"Name") + "' has a BinaryValue that is not base64.")
			}
			a.BinaryValue = b
		}
		out[p.get(item+"Name")] = a
	}
	return out, nil
}

// members reads a list of structures, each as params of its own.
func (p params) members(prefix string) []params {
	var out []params
	for _, n := range p.indexes(prefix + ".member") {
		item := prefix + ".member." + strconv.Itoa(n) + "."
		sub := params{}
		for key, values := range p {
			if rest, ok := strings.CutPrefix(key, item); ok {
				sub[rest] = values
			}
		}
		out = append(out, sub)
	}
	return out
}

// entry is a map entry of a result.
type entry struct {
	Key   string `xml:"key"`
	Value string `xml:"value"`
}

func entries(m map[string]string) []entry {
	out := make([]entry, 0, len(m))
	for k, v := range m {
		out = append(out, entry{Key: k, Value: v})
	}
	slices.SortFunc(out, func(a, b entry) int { return strings.Compare(a.Key, b.Key) })
	return out
}

// writeResult writes the response of an action: its result, if any, and the
// request id.
func writeResult(w http.ResponseWriter, action, requestID string, result any) {
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0"?>` + "\n")
	b.WriteString("<" + action + `Response xmlns="` + xmlNamespace + `">`)
	enc := xml.NewEncoder(&b)
	if result == nil {
		result = struct{}{}
	}
	if err := enc.EncodeElement(result, xml.StartElement{Name: xml.Name{Local: action + "Result"}}); err != nil {
		writeError(w, requestID, err)
		return
	}
	_ = enc.Flush()
	b.WriteString("<ResponseMetadata><RequestId>" + requestID + "</RequestId></ResponseMetadata>")
	b.WriteString("</" + action + "Response>")
	w.Header().Set("Content-Type", xmlContentType)
	_, _ = w.Write(b.Bytes())
}

func writeError(w http.ResponseWriter, requestID string, err error) {
	var apiErr *awsapi.Error
	if !errors.As(err, &apiErr) {
		apiErr = &awsapi.Error{Status: http.StatusInternalServerError, Code: "InternalErrorException", QueryCode: "InternalError", Message: err.Error()}
	}
	code, fault := apiErr.QueryCode, "Sender"
	if code == "" {
		code = apiErr.Code
	}
	if apiErr.Status >= http.StatusInternalServerError {
		fault = "Receiver"
	}
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0"?>` + "\n" + `<ErrorResponse xmlns="` + xmlNamespace + `"><Error><Type>` + fault +
		"</Type><Code>" + escape(code) + "</Code><Message>" + escape(apiErr.Message) + "</Message></Error>" +
		"<RequestId>" + requestID + "</RequestId></ErrorResponse>")
	w.Header().Set("Content-Type", xmlContentType)
	w.WriteHeader(apiErr.Status)
	_, _ = w.Write(b.Bytes())
}

func escape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

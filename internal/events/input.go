package events

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// What a target receives is the event, or what its Input, InputPath or
// InputTransformer makes of it. Paths are the JSONPath subset EventBridge
// documents: $, then .name, ['name'] and [index] steps.

const (
	maxInputPathsMap   = 100
	maxInputTemplate   = 8192
	maxInputPathLength = 256
)

var validPathsMapKey = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// pathStep is one step of a path: a member name or an array index.
type pathStep struct {
	name  string
	index int // -1: a member name
}

func parsePath(path string) ([]pathStep, bool) {
	if !strings.HasPrefix(path, "$") || len(path) > maxInputPathLength {
		return nil, false
	}
	rest := path[1:]
	var steps []pathStep
	for rest != "" {
		switch {
		case rest[0] == '.':
			rest = rest[1:]
			end := strings.IndexAny(rest, ".[")
			if end < 0 {
				end = len(rest)
			}
			if end == 0 {
				return nil, false
			}
			steps = append(steps, pathStep{name: rest[:end], index: -1})
			rest = rest[end:]
		case strings.HasPrefix(rest, "['"):
			end := strings.Index(rest, "']")
			if end < 0 {
				return nil, false
			}
			steps = append(steps, pathStep{name: rest[2:end], index: -1})
			rest = rest[end+2:]
		case rest[0] == '[':
			end := strings.IndexByte(rest, ']')
			if end < 0 {
				return nil, false
			}
			n, err := strconv.Atoi(rest[1:end])
			if err != nil || n < 0 {
				return nil, false
			}
			steps = append(steps, pathStep{index: n})
			rest = rest[end+1:]
		default:
			return nil, false
		}
	}
	return steps, true
}

// selectRaw follows a path through raw JSON, keeping the selected value's
// text as it was, its key order included.
func selectRaw(raw json.RawMessage, path string) (json.RawMessage, bool) {
	steps, ok := parsePath(path)
	if !ok {
		return nil, false
	}
	for _, step := range steps {
		if step.index < 0 {
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) != nil {
				return nil, false
			}
			if raw, ok = obj[step.name]; !ok {
				return nil, false
			}
			continue
		}
		var arr []json.RawMessage
		if json.Unmarshal(raw, &arr) != nil || step.index >= len(arr) {
			return nil, false
		}
		raw = arr[step.index]
	}
	return raw, true
}

// InputTransformer is a target's input transformation.
type InputTransformer struct {
	InputPathsMap map[string]string `json:"InputPathsMap,omitempty"`
	InputTemplate string            `json:"InputTemplate"`
}

func (t *InputTransformer) validate() error {
	if t.InputTemplate == "" {
		return errValidation("Parameter InputTemplate must be specified when InputTransformer is used.")
	}
	if len(t.InputTemplate) > maxInputTemplate {
		return errValidation("InputTemplate is longer than 8192 characters.")
	}
	if len(t.InputPathsMap) > maxInputPathsMap {
		return errValidation("InputPathsMap has more than 100 entries.")
	}
	for key, path := range t.InputPathsMap {
		if !validPathsMapKey.MatchString(key) || strings.HasPrefix(key, "aws.") {
			return errValidation("InputPathsMap has an invalid key: " + key + ". Keys are made of letters, digits, - and _, and do not start with aws.")
		}
		if _, ok := parsePath(path); !ok {
			return errValidation("InputPathsMap has an invalid JSON path for " + key + ": " + path)
		}
	}
	return nil
}

// transformContext is what the reserved variables of a template refer to.
type transformContext struct {
	ruleARN, ruleName string
	ingested          time.Time
	event             []byte // the event as JSON
	eventNoDetail     []byte // the event without its detail
}

// transform fills the template with the values the paths select, by
// EventBridge's quoting rules: inside a JSON string a value is put as text,
// escaped; outside one, in a template that is JSON, a string value keeps its
// quotes and any other value is put as JSON; a template that is not JSON gets
// every value as plain text.
func (t *InputTransformer) transform(ctx transformContext) string {
	values := map[string]json.RawMessage{}
	for key, path := range t.InputPathsMap {
		if v, ok := selectRaw(ctx.event, path); ok {
			values[key] = v
		}
	}
	reserved := map[string]json.RawMessage{
		"aws.events.rule-arn":             quoteJSON(ctx.ruleARN),
		"aws.events.rule-name":            quoteJSON(ctx.ruleName),
		"aws.events.event.ingestion-time": quoteJSON(ctx.ingested.UTC().Format(ingestionTimeFormat)),
		"aws.events.event":                ctx.eventNoDetail,
		"aws.events.event.json":           ctx.event,
	}
	tpl := t.InputTemplate
	trimmed := strings.TrimSpace(tpl)
	jsonTemplate := strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, `"`)
	var out strings.Builder
	inString := false
	for i := 0; i < len(tpl); i++ {
		c := tpl[i]
		if c == '<' {
			if end := strings.IndexByte(tpl[i+1:], '>'); end >= 0 {
				name := tpl[i+1 : i+1+end]
				value, known := values[name]
				if !known {
					value, known = reserved[name]
				}
				_, mapped := t.InputPathsMap[name]
				if known || mapped {
					out.WriteString(render(value, inString, jsonTemplate))
					i += end + 1
					continue
				}
			}
		}
		if c == '\\' && inString && i+1 < len(tpl) {
			out.WriteByte(c)
			i++
			out.WriteByte(tpl[i])
			continue
		}
		if c == '"' && jsonTemplate {
			inString = !inString
		}
		out.WriteByte(c)
	}
	return out.String()
}

const ingestionTimeFormat = "2006-01-02T15:04:05.000Z"

// render is one value of a template; nil is a path that selected nothing.
func render(value json.RawMessage, inString, jsonTemplate bool) string {
	if value == nil {
		if inString || !jsonTemplate {
			return ""
		}
		return "null"
	}
	var text string
	isString := json.Unmarshal(value, &text) == nil
	switch {
	case inString:
		if t := bytes.TrimSpace(value); len(t) > 0 && (t[0] == '{' || t[0] == '[') {
			// An object or array inside a string loses its quotes: "If a JSON
			// path references a JSON object or array, but the variable is
			// referenced in a string, EventBridge removes any internal quotes
			// to ensure a valid string" (eb-transform-target-input.html).
			return unquoteJSON(compact(value))
		}
		if !isString {
			text = compact(value)
		}
		quoted := string(quoteJSON(text))
		return quoted[1 : len(quoted)-1]
	case jsonTemplate:
		return compact(value)
	case isString:
		return text
	default:
		return compact(value)
	}
}

// unquoteJSON drops the quotes that delimit the strings of compact JSON. The
// escapes inside them stay, so the result is valid inside a JSON string.
func unquoteJSON(s string) string {
	var b strings.Builder
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case escaped:
			escaped = false
		case c == '\\':
			escaped = true
		case c == '"':
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func quoteJSON(s string) json.RawMessage {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s) // a string always encodes
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

func compact(raw json.RawMessage) string {
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return string(raw)
	}
	return b.String()
}

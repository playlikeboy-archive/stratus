package sfn

import (
	"fmt"
	"math"
	"time"
)

// The fields of JSONata states. A field that takes a value may hold a
// "{% %}" expression instead, checked when the state runs; a literal is
// checked when the definition is created.

func (s *state) parseJSONataCommon(m map[string]any) error {
	if v, has := m["Next"]; has {
		next, ok := v.(string)
		if !ok || next == "" {
			return fmt.Errorf("Next must be a state name")
		}
		s.next = next
	}
	if v, has := m["End"]; has {
		s.end, _ = v.(bool)
	}
	var err error
	if v, has := m["Output"]; has {
		if s.output, err = compileJSONata(v); err != nil {
			return fmt.Errorf("Output: %w", err)
		}
	}
	if v, has := m["Arguments"]; has {
		if s.args, err = compileJSONata(v); err != nil {
			return fmt.Errorf("Arguments: %w", err)
		}
	}
	if v, has := m["Retry"]; has {
		if s.retry, err = parseRetry(v); err != nil {
			return err
		}
	}
	if v, has := m["Catch"]; has {
		if s.catch, err = parseCatch(v, true); err != nil {
			return err
		}
	}
	s.assign, err = parseAssign(m, true)
	return err
}

// jsonataField compiles the field key when the state has it: an
// expression, or a literal that check accepts.
func (s *state) jsonataField(m map[string]any, key string, check func(any) error) error {
	v, has := m[key]
	if !has {
		return nil
	}
	if str, ok := v.(string); ok {
		if _, isExpr := exprText(str); isExpr {
			t, err := compileJSONata(v)
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			s.setField(key, t)
			return nil
		}
	}
	if err := check(v); err != nil {
		return fmt.Errorf("%s %w", key, err)
	}
	s.setField(key, &jtemplate{lit: v})
	return nil
}

func (s *state) setField(key string, t *jtemplate) {
	if s.jf == nil {
		s.jf = map[string]*jtemplate{}
	}
	s.jf[key] = t
}

func checkNumber(lo, hi float64, integer bool) func(any) error {
	return func(v any) error {
		n, ok := toFloat(v)
		if !ok || n < lo || n > hi || (integer && n != math.Trunc(n)) {
			kind := "a number"
			if integer {
				kind = "an integer"
			}
			return fmt.Errorf("must be %s from %v to %v, or a JSONata expression", kind, lo, hi)
		}
		return nil
	}
}

func checkString(v any) error {
	if _, ok := v.(string); !ok {
		return fmt.Errorf("must be a string or a JSONata expression")
	}
	return nil
}

func checkTimestamp(v any) error {
	str, _ := v.(string)
	if _, err := time.Parse(time.RFC3339, str); err != nil {
		return fmt.Errorf("must be an RFC3339 timestamp or a JSONata expression")
	}
	return nil
}

// checkItems accepts what a Map state iterates over: an array or an object.
func checkItems(v any) error {
	switch v.(type) {
	case []any, map[string]any:
		return nil
	}
	return fmt.Errorf("must be an array, an object or a JSONata expression")
}

func checkAny(any) error { return nil }

func (s *state) parseWaitJSONata(m map[string]any) error {
	_, hasSeconds := m["Seconds"]
	_, hasTimestamp := m["Timestamp"]
	if hasSeconds == hasTimestamp {
		return fmt.Errorf("a Wait state needs exactly one of Seconds and Timestamp")
	}
	if err := s.jsonataField(m, "Seconds", checkNumber(0, 99999999, false)); err != nil {
		return err
	}
	return s.jsonataField(m, "Timestamp", checkTimestamp)
}

func (s *state) parseFailJSONata(m map[string]any) error {
	if err := s.jsonataField(m, "Error", checkString); err != nil {
		return err
	}
	return s.jsonataField(m, "Cause", checkString)
}

func (s *state) parseTaskTimersJSONata(m map[string]any) error {
	if err := s.jsonataField(m, "TimeoutSeconds", checkNumber(1, 99999999, true)); err != nil {
		return err
	}
	if err := s.jsonataField(m, "HeartbeatSeconds", checkNumber(1, 99999999, true)); err != nil {
		return err
	}
	timeout, hasTimeout := toFloat(m["TimeoutSeconds"])
	if heartbeat, has := toFloat(m["HeartbeatSeconds"]); has && hasTimeout && heartbeat >= timeout {
		return fmt.Errorf("HeartbeatSeconds must be smaller than TimeoutSeconds")
	}
	return nil
}

func (s *state) parseMapJSONata(m map[string]any) error {
	if err := s.jsonataField(m, "Items", checkItems); err != nil {
		return err
	}
	if v, has := m["ItemSelector"]; has {
		t, err := compileJSONata(v)
		if err != nil {
			return fmt.Errorf("ItemSelector: %w", err)
		}
		s.setField("ItemSelector", t)
	}
	for _, f := range []struct {
		key    string
		lo, hi float64
	}{{"MaxConcurrency", 0, math.MaxInt32}, {"ToleratedFailureCount", 0, math.MaxInt32}, {"ToleratedFailurePercentage", 0, 100}} {
		if err := s.jsonataField(m, f.key, checkNumber(f.lo, f.hi, true)); err != nil {
			return err
		}
	}
	v, has := m["ItemBatcher"]
	if !has {
		return nil
	}
	b, ok := v.(map[string]any)
	if !ok {
		return fmt.Errorf("ItemBatcher must be an object")
	}
	if err := onlyFields(b, "ItemBatcher", "MaxItemsPerBatch", "MaxInputBytesPerBatch", "BatchInput"); err != nil {
		return err
	}
	s.mapCfg.batch = &batcher{}
	if err := s.jsonataField(b, "MaxItemsPerBatch", checkNumber(1, math.MaxInt32, true)); err != nil {
		return err
	}
	if err := s.jsonataField(b, "MaxInputBytesPerBatch", checkNumber(1, 256*1024, true)); err != nil {
		return err
	}
	if bi, has := b["BatchInput"]; has {
		t, err := compileJSONata(bi)
		if err != nil {
			return fmt.Errorf("BatchInput: %w", err)
		}
		s.setField("BatchInput", t)
	}
	return nil
}

// parseJSONataRule compiles a Choice rule of a JSONata state.
func parseJSONataRule(v any) (*rule, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("a Choice rule must be an object")
	}
	if err := onlyFields(m, "a Choice rule", "Condition", "Next", "Output", "Assign"); err != nil {
		return nil, err
	}
	r := &rule{}
	next, ok := m["Next"].(string)
	if !ok || next == "" {
		return nil, fmt.Errorf("a Choice rule needs a Next")
	}
	r.next = next
	c, has := m["Condition"]
	if !has {
		return nil, fmt.Errorf("a Choice rule of a JSONata state needs a Condition")
	}
	var err error
	if str, isStr := c.(string); isStr {
		if _, isExpr := exprText(str); !isExpr {
			return nil, fmt.Errorf("Condition must be a boolean or a JSONata expression")
		}
	} else if _, isBool := c.(bool); !isBool {
		return nil, fmt.Errorf("Condition must be a boolean or a JSONata expression")
	}
	if r.condition, err = compileJSONata(c); err != nil {
		return nil, fmt.Errorf("Condition: %w", err)
	}
	if o, has := m["Output"]; has {
		if r.output, err = compileJSONata(o); err != nil {
			return nil, fmt.Errorf("Output: %w", err)
		}
	}
	if r.assign, err = parseAssign(m, true); err != nil {
		return nil, err
	}
	return r, nil
}

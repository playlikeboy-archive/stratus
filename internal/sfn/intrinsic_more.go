package sfn

import (
	"crypto/md5"  //nolint:gosec // States.Hash offers MD5
	"crypto/sha1" //nolint:gosec // States.Hash offers SHA-1
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"hash"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"unicode/utf8"
)

// The limits Step Functions puts on intrinsic function arguments.
const (
	maxIntrinsicString = 10000 // characters of a Base64Encode, Base64Decode or Hash input
	maxArrayRange      = 1000  // items States.ArrayRange may return
)

func argArray(fn string, v any, which string) ([]any, error) {
	a, ok := v.([]any)
	if !ok {
		return nil, intrinsicFailure("%s: the %s argument must be an array, got %s", fn, which, encodeJSON(v))
	}
	return a, nil
}

func argString(fn string, v any, which string) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", intrinsicFailure("%s: the %s argument must be a string, got %s", fn, which, encodeJSON(v))
	}
	return s, nil
}

// argInt reads an integer argument. Like Step Functions, it rounds a number
// that is not whole to the nearest integer, and refuses one outside the
// range of a 32-bit integer.
func argInt(fn string, v any, which string) (int, error) {
	f, ok := toFloat(v)
	if !ok {
		return 0, intrinsicFailure("%s: the %s argument must be a number, got %s", fn, which, encodeJSON(v))
	}
	f = math.Floor(f + 0.5)
	if f < math.MinInt32 || f > math.MaxInt32 {
		return 0, intrinsicFailure("%s: the %s argument must be an integer from %d to %d", fn, which, math.MinInt32, math.MaxInt32)
	}
	return int(f), nil
}

func fnArrayPartition(a []any) (any, error) {
	const fn = "States.ArrayPartition"
	arr, err := argArray(fn, a[0], "first")
	if err != nil {
		return nil, err
	}
	size, err := argInt(fn, a[1], "chunk size")
	if err != nil {
		return nil, err
	}
	if size <= 0 {
		return nil, intrinsicFailure("%s: the chunk size must be a positive integer, got %d", fn, size)
	}
	out := []any{}
	for i := 0; i < len(arr); i += size {
		out = append(out, append([]any{}, arr[i:min(i+size, len(arr))]...))
	}
	return out, nil
}

func fnArrayContains(a []any) (any, error) {
	arr, err := argArray("States.ArrayContains", a[0], "first")
	if err != nil {
		return nil, err
	}
	want := canonicalJSON(a[1])
	for _, v := range arr {
		if canonicalJSON(v) == want {
			return true, nil
		}
	}
	return false, nil
}

func fnArrayRange(a []any) (any, error) {
	const fn = "States.ArrayRange"
	var n [3]int
	for i, which := range []string{"start", "end", "step"} {
		v, err := argInt(fn, a[i], which)
		if err != nil {
			return nil, err
		}
		n[i] = v
	}
	first, last, step := n[0], n[1], n[2]
	if step == 0 {
		return nil, intrinsicFailure("%s: the step must not be 0", fn)
	}
	out := []any{}
	for v := first; (step > 0 && v <= last) || (step < 0 && v >= last); v += step {
		if len(out) == maxArrayRange {
			return nil, intrinsicFailure("%s: the range has more than %d items", fn, maxArrayRange)
		}
		out = append(out, v)
	}
	return out, nil
}

func fnArrayGetItem(a []any) (any, error) {
	const fn = "States.ArrayGetItem"
	arr, err := argArray(fn, a[0], "first")
	if err != nil {
		return nil, err
	}
	i, err := argInt(fn, a[1], "index")
	if err != nil {
		return nil, err
	}
	if i < 0 || i >= len(arr) {
		return nil, intrinsicFailure("%s: the index %d is out of the bounds of an array of %d items", fn, i, len(arr))
	}
	return arr[i], nil
}

func fnArrayLength(a []any) (any, error) {
	arr, err := argArray("States.ArrayLength", a[0], "first")
	if err != nil {
		return nil, err
	}
	return len(arr), nil
}

func fnArrayUnique(a []any) (any, error) {
	arr, err := argArray("States.ArrayUnique", a[0], "first")
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	out := []any{}
	for _, v := range arr {
		if key := canonicalJSON(v); !seen[key] {
			seen[key] = true
			out = append(out, v)
		}
	}
	return out, nil
}

func limitedString(fn string, v any) (string, error) {
	s, err := argString(fn, v, "first")
	if err != nil {
		return "", err
	}
	if utf8.RuneCountInString(s) > maxIntrinsicString {
		return "", intrinsicFailure("%s: the input is longer than %d characters", fn, maxIntrinsicString)
	}
	return s, nil
}

func fnBase64Encode(a []any) (any, error) {
	s, err := limitedString("States.Base64Encode", a[0])
	if err != nil {
		return nil, err
	}
	return base64.StdEncoding.EncodeToString([]byte(s)), nil
}

func fnBase64Decode(a []any) (any, error) {
	const fn = "States.Base64Decode"
	s, err := limitedString(fn, a[0])
	if err != nil {
		return nil, err
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, intrinsicFailure("%s: the input is not valid base64: %v", fn, err)
	}
	if !utf8.Valid(b) {
		return nil, intrinsicFailure("%s: the decoded data is not UTF-8 text", fn)
	}
	return string(b), nil
}

var hashes = map[string]func() hash.Hash{
	"MD5": md5.New, "SHA-1": sha1.New, "SHA-256": sha256.New, "SHA-384": sha512.New384, "SHA-512": sha512.New,
}

func fnHash(a []any) (any, error) {
	const fn = "States.Hash"
	alg, err := argString(fn, a[1], "algorithm")
	if err != nil {
		return nil, err
	}
	newHash, ok := hashes[alg]
	if !ok {
		return nil, intrinsicFailure("%s: the algorithm must be one of MD5, SHA-1, SHA-256, SHA-384 and SHA-512, got %q", fn, alg)
	}
	if a[0] == nil {
		return nil, intrinsicFailure("%s: the data to hash must not be null", fn)
	}
	data := stringify(a[0])
	if utf8.RuneCountInString(data) > maxIntrinsicString {
		return nil, intrinsicFailure("%s: the input is longer than %d characters", fn, maxIntrinsicString)
	}
	h := newHash()
	h.Write([]byte(data))
	return hex.EncodeToString(h.Sum(nil)), nil
}

func fnJSONMerge(a []any) (any, error) {
	const fn = "States.JsonMerge"
	left, ok1 := a[0].(map[string]any)
	right, ok2 := a[1].(map[string]any)
	if !ok1 || !ok2 {
		return nil, intrinsicFailure("%s: the first two arguments must be JSON objects", fn)
	}
	deep, ok := a[2].(bool)
	if !ok {
		return nil, intrinsicFailure("%s: the third argument must be a boolean", fn)
	}
	return mergeObjects(left, right, deep), nil
}

// mergeObjects returns left with the fields of right on top; deep merges
// the objects both have under the same key instead of replacing them.
func mergeObjects(left, right map[string]any, deep bool) map[string]any {
	out := maps.Clone(left)
	for k, rv := range right {
		lo, lok := out[k].(map[string]any)
		ro, rok := rv.(map[string]any)
		if deep && lok && rok {
			out[k] = mergeObjects(lo, ro, true)
			continue
		}
		out[k] = rv
	}
	return out
}

func fnMathRandom(a []any) (any, error) {
	const fn = "States.MathRandom"
	lo, err := argInt(fn, a[0], "start")
	if err != nil {
		return nil, err
	}
	hi, err := argInt(fn, a[1], "end")
	if err != nil {
		return nil, err
	}
	if hi <= lo {
		return nil, intrinsicFailure("%s: the end must be greater than the start", fn)
	}
	r := rand.IntN //nolint:gosec // not security
	if len(a) == 3 {
		seed, err := argInt(fn, a[2], "seed")
		if err != nil {
			return nil, err
		}
		r = rand.New(rand.NewPCG(uint64(int64(seed)), 0)).IntN //nolint:gosec // seeded on purpose
	}
	return lo + r(hi-lo), nil
}

func fnMathAdd(a []any) (any, error) {
	const fn = "States.MathAdd"
	x, err := argInt(fn, a[0], "first")
	if err != nil {
		return nil, err
	}
	y, err := argInt(fn, a[1], "second")
	if err != nil {
		return nil, err
	}
	return x + y, nil
}

// fnStringSplit splits at every character of the delimiter and drops the
// empty pieces, as Step Functions does.
func fnStringSplit(a []any) (any, error) {
	const fn = "States.StringSplit"
	s, err := argString(fn, a[0], "first")
	if err != nil {
		return nil, err
	}
	sep, err := argString(fn, a[1], "delimiter")
	if err != nil {
		return nil, err
	}
	out := []any{}
	for _, part := range strings.FieldsFunc(s, func(r rune) bool { return strings.ContainsRune(sep, r) }) {
		out = append(out, part)
	}
	if sep == "" && s != "" {
		out = []any{s}
	}
	return out, nil
}

// canonicalJSON renders a value so that equal JSON values, 1 and 1.0
// included, render the same.
func canonicalJSON(v any) string { return encodeJSON(numbersAsFloats(v)) }

func numbersAsFloats(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = numbersAsFloats(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = numbersAsFloats(e)
		}
		return out
	}
	if f, ok := toFloat(v); ok {
		return f
	}
	return v
}

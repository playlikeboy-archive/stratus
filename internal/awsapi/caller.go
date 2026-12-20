package awsapi

import (
	"context"
	"net/http"
	"strings"
)

// Caller is who a request comes from, as far as the emulator can tell
// without checking a signature. The server resolves it once per request and
// keeps it in the request's context.
type Caller struct {
	// AccessKeyID is the access key the request was signed with; empty for
	// an unsigned request.
	AccessKeyID string
	// Account is the account the request acts in: that of the key when IAM
	// or STS of this emulator issued it, else the key itself when it is an
	// account id (twelve digits), else the account an access key mapping
	// gives it, else the emulator's default account.
	Account string
	// PrincipalARN is the IAM user, or the assumed-role or federated
	// session, behind a key the emulator issued; for any other key it is the
	// account's root user, "arn:aws:iam::<account>:root".
	PrincipalARN string
	// Issued reports whether IAM or STS of this emulator issued the key:
	// only then does PrincipalARN name more than the account.
	Issued bool
	// Internal marks a request the emulator makes itself: the web panel's,
	// or a call one service makes on another's behalf. IAM enforcement
	// never applies to it.
	Internal bool
}

type callerKey struct{}

// WithCaller returns ctx carrying c.
func WithCaller(ctx context.Context, c Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, c)
}

// CallerOf returns the caller the server resolved for the request of ctx.
func CallerOf(ctx context.Context) (Caller, bool) {
	c, ok := ctx.Value(callerKey{}).(Caller)
	return c, ok
}

// AccessKeyID is the access key id r was signed with: from its SigV4
// Authorization header, a presigned URL's X-Amz-Credential, or a SigV2
// "AWS <key>:<signature>" header or AWSAccessKeyId parameter. It is empty
// for an unsigned request. The signature is never checked.
func AccessKeyID(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if _, rest, ok := strings.Cut(auth, "Credential="); ok {
		key, _, _ := strings.Cut(rest, "/")
		return strings.TrimSpace(key)
	}
	if rest, ok := strings.CutPrefix(auth, "AWS "); ok {
		key, _, _ := strings.Cut(rest, ":")
		return strings.TrimSpace(key)
	}
	if raw := r.URL.RawQuery; strings.Contains(raw, "X-Amz-Credential=") || strings.Contains(raw, "AWSAccessKeyId=") {
		q := r.URL.Query()
		if c := q.Get("X-Amz-Credential"); c != "" {
			key, _, _ := strings.Cut(c, "/")
			return strings.TrimSpace(key)
		}
		return q.Get("AWSAccessKeyId")
	}
	return ""
}

// IsAccountID reports whether s has the form of an account id: twelve digits.
func IsAccountID(s string) bool {
	if len(s) != 12 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ARNAccount is the account an ARN names; empty when it names none, as an
// S3 bucket's ARN, or is not an ARN.
func ARNAccount(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) < 6 || parts[0] != "arn" {
		return ""
	}
	return parts[4]
}

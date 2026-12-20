package awsapi

import (
	"encoding/json"
	"net/http"
)

// Access is one thing a request does, as IAM authorizes it: an action on a
// resource. A request that touches several resources, or needs several
// permissions, is several accesses, and is allowed when all of them are.
type Access struct {
	// Action is the IAM action, such as "s3:GetObject". It often differs
	// from the API operation's name; the Service Authorization Reference
	// names it.
	Action string
	// Resource is the ARN of the resource, or "*" for an action without one.
	Resource string
	// ResourceAccount is the account that owns the resource, for an ARN
	// that names none (an S3 bucket). Empty: the ARN's account.
	ResourceAccount string
	// Context holds the condition keys of the service ("s3:prefix",
	// "sqs:MessageAttribute"...). The global keys (aws:CurrentTime,
	// aws:SecureTransport...) are the authorizer's to add.
	Context map[string][]string
	// Policy is the resource-based policy of the resource, as JSON: a
	// bucket policy, a queue policy, a role's trust policy. Empty: none.
	Policy string
	// PolicyRequired makes the resource-based policy necessary even within
	// one account, as for the trust policy of a role.
	PolicyRequired bool
	// Federated overrides the caller: the identity provider of an
	// AssumeRoleWithWebIdentity or AssumeRoleWithSAML request.
	Federated string
}

// Denial is an access IAM refused.
type Denial struct {
	Access Access
	// Message is AWS's text: "User: <arn> is not authorized to perform:
	// <action> on resource: <arn> because no identity-based policy allows
	// the <action> action".
	Message string
}

// Authorizer decides whether a request may do what it asks. A service that
// has one asks it before it runs an operation; a service without one (IAM
// enforcement is off) checks nothing.
type Authorizer interface {
	// Authorize returns nil when the caller of r may make every access,
	// else the first one that is refused.
	Authorize(r *http.Request, accesses ...Access) *Denial
}

// Allow is the access of action on resource.
func Allow(action, resource string) Access {
	if resource == "" {
		resource = "*"
	}
	return Access{Action: action, Resource: resource}
}

// With returns a with the resource-based policy doc.
func (a Access) With(policy string) Access {
	a.Policy = policy
	return a
}

// Key returns a with the condition key set to values; an empty value is
// left out, as a key the request does not carry.
func (a Access) Key(name string, values ...string) Access {
	kept := make([]string, 0, len(values))
	for _, v := range values {
		if v != "" {
			kept = append(kept, v)
		}
	}
	if len(kept) == 0 {
		return a
	}
	ctx := make(map[string][]string, len(a.Context)+1)
	for k, v := range a.Context {
		ctx[k] = v
	}
	ctx[name] = kept
	a.Context = ctx
	return a
}

// ResourceTags returns a with the tags of the resource (aws:ResourceTag).
func (a Access) ResourceTags(tags map[string]string) Access {
	for k, v := range tags {
		a = a.Key("aws:ResourceTag/"+k, v)
	}
	return a
}

// RequestTags returns a with the tags the request passes (aws:RequestTag
// and aws:TagKeys).
func (a Access) RequestTags(tags map[string]string) Access {
	keys := make([]string, 0, len(tags))
	for k, v := range tags {
		keys = append(keys, k)
		a = a.Key("aws:RequestTag/"+k, v)
	}
	return a.Key("aws:TagKeys", keys...)
}

// DecodeLenient reads the JSON body of a request into v, a struct of the
// members that name the request's resources, typed as the operation's own
// input has them. Whatever else the body holds, and a member of the wrong
// type, is ignored: the operation reports those. Decoding into a struct
// folds case and resolves duplicate members exactly as the operation's own
// decoding does, so both always see the same resource.
func DecodeLenient(body []byte, v any) {
	if len(body) > 0 {
		_ = json.Unmarshal(body, v)
	}
}

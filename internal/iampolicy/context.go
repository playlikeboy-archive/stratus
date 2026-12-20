package iampolicy

import "strings"

type principalKind int

const (
	kindAnonymous principalKind = iota
	kindRoot
	kindUser
	kindRole
	kindSession       // an assumed-role session
	kindFederatedUser // a GetFederationToken session
	kindService
	kindWebIdentity // a caller of AssumeRoleWithWebIdentity or AssumeRoleWithSAML
	kindOther
)

// who is the caller, worked out once per evaluation.
type who struct {
	kind         principalKind
	arn          string
	account      string
	userID       string
	userName     string // IAM users only
	roleName     string // sessions
	roleID       string // sessions: the part of the user id before ':'
	sourceARN    string
	service      string
	federated    string
	unrestricted bool
	derived      [][2]string // condition keys about the caller, lowercased
}

func identify(p *Principal) who {
	w := who{arn: p.ARN, account: p.Account, userID: p.UserID, sourceARN: p.SourceARN,
		service: p.Service, federated: p.Federated, unrestricted: p.Unrestricted}
	switch {
	case p.Service != "":
		w.kind = kindService
	case p.ARN == "" && p.Federated != "":
		w.kind = kindWebIdentity
	case p.ARN == "":
		w.kind = kindAnonymous
	default:
		w.kind = kindOther
		if a, ok := parseARN(p.ARN); ok {
			if w.account == "" {
				w.account = a.account
			}
			switch {
			case a.service == "iam" && a.resource == "root":
				w.kind = kindRoot
				w.unrestricted = true
			case a.service == "iam" && strings.HasPrefix(a.resource, "user/"):
				w.kind = kindUser
				w.userName = lastSegment(a.resource)
			case a.service == "iam" && strings.HasPrefix(a.resource, "role/"):
				w.kind = kindRole
				w.roleName = lastSegment(a.resource)
			case a.service == "sts" && strings.HasPrefix(a.resource, "assumed-role/"):
				w.kind = kindSession
				parts := strings.Split(a.resource, "/")
				if len(parts) >= 3 {
					w.roleName = parts[1]
				}
				if w.sourceARN == "" && w.roleName != "" {
					w.sourceARN = "arn:" + a.partition + ":iam::" + a.account + ":role/" + w.roleName
				}
				if id, _, ok := strings.Cut(p.UserID, ":"); ok {
					w.roleID = id
				}
			case a.service == "sts" && strings.HasPrefix(a.resource, "federated-user/"):
				w.kind = kindFederatedUser
			}
		}
	}

	add := func(k, v string) {
		if v != "" {
			w.derived = append(w.derived, [2]string{k, v})
		}
	}
	add("aws:principalaccount", w.account)
	switch w.kind {
	case kindRoot:
		add("aws:principalarn", w.arn)
		add("aws:principaltype", "Account")
		if w.userID == "" {
			w.userID = w.account
		}
	case kindUser:
		add("aws:principalarn", w.arn)
		add("aws:principaltype", "User")
		add("aws:username", w.userName)
	case kindSession, kindRole:
		// For a role session aws:PrincipalArn is the role's ARN.
		if w.kind == kindSession {
			add("aws:principalarn", w.sourceARN)
		} else {
			add("aws:principalarn", w.arn)
		}
		add("aws:principaltype", "AssumedRole")
	case kindFederatedUser:
		add("aws:principalarn", w.arn)
		add("aws:principaltype", "FederatedUser")
	case kindAnonymous:
		add("aws:principaltype", "Anonymous")
		if w.userID == "" {
			w.userID = "anonymous"
		}
	case kindOther:
		add("aws:principalarn", w.arn)
	case kindService:
		add("aws:principalservicename", w.service)
	}
	add("aws:userid", w.userID)
	if w.kind == kindService {
		add("aws:principalisawsservice", "true")
	} else {
		add("aws:principalisawsservice", "false")
	}
	return w
}

// evalContext is one evaluation: the request and what is derived from it.
type evalContext struct {
	req *Request
	who who
}

func newEvalContext(req *Request) *evalContext {
	return &evalContext{req: req, who: identify(&req.Principal)}
}

// lookup returns the values of a condition key, given lowercased: from the
// request's context, whatever the case of its keys, then from the caller.
func (ec *evalContext) lookup(key string) ([]string, bool) {
	if v, ok := ec.req.Context[key]; ok {
		return v, true
	}
	for k, v := range ec.req.Context {
		if strings.EqualFold(k, key) {
			return v, true
		}
	}
	for _, kv := range ec.who.derived {
		if kv[0] == key {
			return []string{kv[1]}, true
		}
	}
	return nil, false
}

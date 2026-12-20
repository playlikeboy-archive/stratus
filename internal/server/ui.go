package server

import (
	"embed"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/sfn"
)

// The web UI: one page that htmx refreshes with server-rendered fragments.
// It needs no build step and no network: htmx is embedded.

//go:embed ui/favicon.svg ui/fields.html ui/dropdown.js ui/overview.js ui/page.html ui/resources.html ui/detail.html ui/services.html ui/style.css ui/htmx-2.0.4.min.js
var uiFiles embed.FS

var uiTemplates = template.Must(template.New("").Funcs(template.FuncMap{
	"bytes":     formatBytes,
	"time":      func(t time.Time) string { return t.Local().Format("2006-01-02 15:04:05") },
	"deref":     func(s *string) string { return *s },
	"decode":    func(s string) decodedRecord { return decodePayload([]byte(s), nil) },
	"hasPrefix": strings.HasPrefix,
	"hasSuffix": strings.HasSuffix,
	"len64":     func(b []byte) int64 { return int64(len(b)) },
	"uid":       uid,
	"field":     field,
	"val":       val,
	"choose":    choose,
	"choices":   choices,
	"queueChoices": func(qs []queueSummary) []choice {
		names := make([]string, len(qs))
		for i, q := range qs {
			names[i] = q.Name
		}
		return choices("None", names)
	},
	"resourceTypes": func() []choice { return resourceTypes },
	"keyTypes":      func() []choice { return keyTypeChoices },
	"statusFilter":  func() []choice { return withEmpty("Any status", executionStatuses) },
	"keyType":       keyType,
	"projection":    projection,
	"status":        statusLabel,
	"retention":     retention,
	"enum":          humanEnum,
	"pathEscape":    url.PathEscape,
	"queryEscape":   url.QueryEscape,
	"arnName":       lastARNPart,
	"uiServices":    func() []choice { return uiServices },
	"opt":           func(empty string, values []string) []choice { return choices(empty, values) },
	"labelled":      withEmpty,
	"jsonText":      jsonText,
	"filterScopes":  func() []choice { return filterScopes },
	"mappingStates": func() []choice {
		return withEmpty("Any state", []choice{{"Enabled", "Enabled"}, {"Disabled", "Disabled"}})
	},
	"ruleStates": func() []choice {
		return withEmpty("Any state", []choice{{"ENABLED", "Enabled"}, {"DISABLED", "Disabled"}})
	},
	"epochTime":      fromEpoch,
	"pathPrefix":     func(p string) string { return strings.TrimSuffix(p, "/") },
	"parameterTypes": func() []choice { return parameterTypes },
	"paramValue":     paramValue,
	"seconds":        func(n int) string { return humanDuration(time.Duration(n) * time.Second) },
	"defaultTrust":   func() string { return defaultTrust },
	"storedNames":    storedNames,
	"defaultPolicy":  func() string { return defaultPolicy },
	"iamLink": func(kind, name string) string {
		return "/_stratus/ui/" + iamPrefixes[kind] + "/" + url.PathEscape(name)
	},
}).ParseFS(uiFiles, "ui/fields.html", "ui/page.html", "ui/resources.html", "ui/detail.html", "ui/services.html"))

func (s *account) registerUI() {
	s.control.HandleFunc("GET /_stratus/{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/_stratus/ui", http.StatusFound)
	})
	s.control.HandleFunc("GET /_stratus/ui", s.handleUIPage)
	s.control.HandleFunc("GET /_stratus/ui/account", s.server.handleUIAccount)
	s.control.HandleFunc("GET /_stratus/ui/htmx.min.js", serveUIFile("ui/htmx-2.0.4.min.js", "text/javascript; charset=utf-8"))
	s.control.HandleFunc("GET /_stratus/ui/dropdown.js", serveUIFile("ui/dropdown.js", "text/javascript; charset=utf-8"))
	s.control.HandleFunc("GET /_stratus/ui/overview.js", serveUIFile("ui/overview.js", "text/javascript; charset=utf-8"))
	s.control.HandleFunc("GET /_stratus/ui/favicon.svg", serveUIFile("ui/favicon.svg", "image/svg+xml"))
	s.control.HandleFunc("GET /_stratus/ui/style.css", serveUIFile("ui/style.css", "text/css; charset=utf-8"))
	s.control.HandleFunc("GET /_stratus/ui/resources", s.handleUIResources)
	s.control.HandleFunc("GET /_stratus/ui/create-form", s.handleUICreateForm)
	s.registerUIDetails()
	s.registerUISNS()
	s.registerUILambda()
	s.registerUIEvents()
	s.registerUISecrets()
	s.registerUIIAM()
	s.control.HandleFunc("POST /_stratus/ui/reset", s.uiAction(func(*http.Request) (string, error) {
		if err := s.server.Reset(); err != nil {
			return "", err
		}
		return "Reset to the manifest's resources.", nil
	}))
	s.control.HandleFunc("POST /_stratus/ui/expire-ttl", s.uiAction(func(*http.Request) (string, error) {
		return fmt.Sprintf("Deleted %d expired DynamoDB items.", s.server.ExpireTTL()), nil
	}))
	s.control.HandleFunc("POST /_stratus/ui/sqs/purge", s.uiAction(func(r *http.Request) (string, error) {
		name := r.FormValue("name")
		if err := s.targets.SQS.Purge(name); err != nil {
			return "", err
		}
		return "Purged queue " + name + ".", nil
	}))
	s.control.HandleFunc("POST /_stratus/ui/s3/empty", s.uiAction(func(r *http.Request) (string, error) {
		name := r.FormValue("name")
		n, err := s.targets.S3.EmptyBucket(name)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Emptied bucket %s: %d keys removed.", name, n), nil
	}))
}

func (s *account) handleUIPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = uiTemplates.ExecuteTemplate(w, "page.html", s.overview(""))
}

func serveUIFile(name, contentType string) http.HandlerFunc {
	body, _ := uiFiles.ReadFile(name) // embedded: cannot fail
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = w.Write(body)
	}
}

func (s *account) handleUIResources(w http.ResponseWriter, _ *http.Request) {
	s.renderResources(w, "")
}

// uiAction runs a change asked for from the UI and answers with the
// refreshed resources and what happened. It takes only requests htmx made:
// a plain form on another site cannot set the HX-Request header, so it
// cannot reset or purge the emulator behind its user's back.
func (s *account) uiAction(do func(*http.Request) (string, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("HX-Request") != "true" {
			http.Error(w, "only the stratus UI may post here", http.StatusForbidden)
			return
		}
		notice, err := do(r)
		if err != nil {
			notice = "Failed: " + err.Error()
		}
		s.renderResources(w, notice)
	}
}

func (s *account) renderResources(w http.ResponseWriter, notice string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = uiTemplates.ExecuteTemplate(w, "resources.html", s.overview(notice))
}

// handleUICreateForm answers with the settings of the kind of resource
// chosen in the create panel.
func (s *account) handleUICreateForm(w http.ResponseWriter, r *http.Request) {
	o := s.overview("")
	o.Kind = r.URL.Query().Get("type")
	if o.Kind == "schedule" {
		o.GroupNames, o.CreateTargets = s.groupNames(), s.targetChoices(true)
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = uiTemplates.ExecuteTemplate(w, "create-form", o)
}

// resourceTypes are the kinds of resource the create panel makes.
var resourceTypes = []choice{
	{"", "Choose a type"}, {"queue", "SQS queue"}, {"stream", "Kinesis stream"}, {"bucket", "S3 bucket"},
	{"table", "DynamoDB table"}, {"machine", "Step Functions state machine"}, {"topic", "SNS topic"}, {"function", "Lambda function"},
	{"bus", "EventBridge event bus"}, {"schedule", "EventBridge Scheduler schedule"}, {"schedule-group", "EventBridge Scheduler schedule group"},
	{"secret", "Secrets Manager secret"}, {"parameter", "SSM parameter"},
	{"role", "IAM role"}, {"user", "IAM user"}, {"group", "IAM group"}, {"policy", "IAM managed policy"},
}

// filterScopes are what an SNS filter policy can read.
var filterScopes = []choice{{"MessageAttributes", "The message attributes"}, {"MessageBody", "The message body (JSON)"}}

// parameterTypes are the types of an SSM parameter.
var parameterTypes = []choice{{"String", "String"}, {"StringList", "StringList (comma-separated)"}, {"SecureString", "SecureString (shown only when revealed)"}}

// parameterValue is how a template shows a parameter's value: as it is, or
// behind a Reveal that posts to URL.
type parameterValue struct {
	URL, Value string
	Secure     bool
}

func paramValue(self, name string, version int64, typ, value string) parameterValue {
	return parameterValue{URL: revealURL(self, name, version), Value: value, Secure: typ == "SecureString"}
}

// uiServices are the services of the overview, in the order it shows them,
// with the names its filter buttons show.
var uiServices = []choice{
	{"sqs", "SQS"}, {"sns", "SNS"}, {"events", "EventBridge"}, {"scheduler", "Scheduler"},
	{"kinesis", "Kinesis"}, {"dynamodb", "DynamoDB"}, {"s3", "S3"},
	{"lambda", "Lambda"}, {"states", "Step Functions"},
	{"secretsmanager", "Secrets Manager"}, {"ssm", "SSM"}, {"iam", "IAM"},
}

// overview is everything the UI shows.
type overview struct {
	Kind    string // the kind chosen in the create panel
	Notice  string
	Region  string
	Account string
	// Accounts are the emulator's accounts, for the switcher; empty when
	// the default account is the only one.
	Accounts   []string
	Services   []string
	At         string
	Queues     []queueSummary
	Streams    []kinesis.StreamSummary
	Buckets    []s3.BucketSummary
	Tables     []dynamodb.TableSummary
	Machines   []sfn.MachineSummary
	Topics     []topicSummary
	Functions  []functionSummary
	Buses      []busSummary
	Groups     []groupSummary
	Secrets    []secretSummary
	Paths      []pathSummary
	Identities []iamSummary
	// For the create form of a schedule only: its groups and targets.
	GroupNames    []string
	CreateTargets []choice
}

type queueSummary struct {
	Name                       string
	Visible, InFlight, Delayed int
	DeadLetter                 bool
}

func (s *account) overview(notice string) overview {
	t := s.targets
	return overview{
		Notice:     notice,
		Region:     s.identity.Region,
		Account:    s.identity.Account,
		Accounts:   s.server.switchableAccounts(),
		Services:   s.server.gateway.Services(),
		At:         time.Now().Format("15:04:05"),
		Queues:     s.queueSummaries(),
		Streams:    t.Kinesis.Streams(),
		Buckets:    t.S3.Buckets(),
		Tables:     t.DynamoDB.Tables(),
		Machines:   t.SFN.StateMachines(),
		Topics:     s.topicSummaries(),
		Functions:  s.functionSummaries(),
		Buses:      s.busSummaries(),
		Groups:     s.groupSummaries(),
		Secrets:    s.secretSummaries(),
		Paths:      s.pathSummaries(),
		Identities: s.iamSummaries(),
	}
}

func (s *account) queueSummaries() []queueSummary {
	var out []queueSummary
	for _, name := range s.targets.SQS.ListQueues("") {
		attrs, err := s.targets.SQS.Attributes(name)
		if err != nil {
			continue // deleted since it was listed
		}
		n := func(key string) int { v, _ := strconv.Atoi(attrs[key]); return v }
		out = append(out, queueSummary{
			Name:       name,
			Visible:    n("ApproximateNumberOfMessages"),
			InFlight:   n("ApproximateNumberOfMessagesNotVisible"),
			Delayed:    n("ApproximateNumberOfMessagesDelayed"),
			DeadLetter: attrs["RedrivePolicy"] != "",
		})
	}
	return out
}

// formatBytes is a size for people: 512 B, 3.4 KiB, 12.0 MiB.
func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatInt(n, 10) + " B"
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// uiAccountCookie names the account the panel shows.
const uiAccountCookie = "stratus-account"

// uiAccount is the account the panel shows for the request: the one chosen
// with the switcher, kept in a cookie, while the emulator has it; else the
// default account.
func (s *Server) uiAccount(r *http.Request) *account {
	if c, err := r.Cookie(uiAccountCookie); err == nil {
		if a := s.lookup(c.Value); a != nil {
			return a
		}
	}
	return s.account
}

// switchableAccounts lists the accounts for the panel's switcher; nil when
// there is only the default account, so that the panel looks as it always did.
func (s *Server) switchableAccounts() []string {
	if !s.several() {
		return nil
	}
	return s.accountIDs()
}

// handleUIAccount chooses the account the panel shows, ?id=, and goes back
// to the overview.
func (s *Server) handleUIAccount(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if s.lookup(id) == nil {
		http.Error(w, "stratus has no account "+id, http.StatusNotFound)
		return
	}
	http.SetCookie(w, &http.Cookie{Name: uiAccountCookie, Value: id, Path: "/_stratus/", HttpOnly: true, SameSite: http.SameSiteLaxMode})
	http.Redirect(w, r, "/_stratus/ui", http.StatusFound)
}

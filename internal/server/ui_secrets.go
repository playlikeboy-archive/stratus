package server

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Secrets Manager secrets and SSM parameters in the panel. Their values are
// never part of the overview or of a page's refreshed data: a value is
// fetched only when its Reveal is opened, and shown next to it. Changes go
// through the two services' APIs.

const (
	secretsTarget = "secretsmanager."
	ssmTarget     = "AmazonSSM."
	smJSON        = "application/x-amz-json-1.1"
)

// ---------- Secrets Manager ----------

type secretEntry struct {
	ARN, Name, Description, KmsKeyId               string //nolint:revive // the wire names
	CreatedDate                                    float64
	LastChangedDate, LastAccessedDate, DeletedDate *float64
	LastRotatedDate, NextRotationDate              *float64
	RotationEnabled                                *bool
	Tags                                           []struct{ Key, Value string }
	SecretVersionsToStages, VersionIdsToStages     map[string][]string
	RotationLambdaARN                              string
	RotationRules                                  *struct{ AutomaticallyAfterDays int64 }
}

// Deleted tells whether the secret is scheduled for deletion.
func (e secretEntry) Deleted() bool { return e.DeletedDate != nil }

type secretSummary struct {
	Name     string
	Versions int
	Deleted  bool
	Changed  time.Time
}

type secretInfo struct {
	Entry    secretEntry
	Created  time.Time
	Changed  time.Time
	Accessed time.Time
	Deleted  time.Time
	Tags     map[string]string
	Versions []secretVersion
}

type secretVersion struct {
	VersionId        string //nolint:revive // the wire name
	VersionStages    []string
	CreatedDate      float64
	LastAccessedDate *float64
}

// Created is when the version was made.
func (v secretVersion) Created() time.Time { return fromEpoch(v.CreatedDate) }

// revealed is a value fetched by an explicit Reveal.
type revealed struct {
	Value, Note, Error string
}

func fromEpoch(f float64) time.Time {
	return time.UnixMilli(int64(f * 1000))
}

func epochOf(f *float64) time.Time {
	if f == nil {
		return time.Time{}
	}
	return fromEpoch(*f)
}

func (s *account) secretsCall(action string, in, out any) error {
	return s.callJSONOut(secretsTarget+action, smJSON, in, out)
}

func (s *account) secretEntries() []secretEntry {
	var all []secretEntry
	token := ""
	for {
		in := map[string]any{"IncludePlannedDeletion": true, "MaxResults": 100}
		if token != "" {
			in["NextToken"] = token
		}
		var out struct {
			SecretList []secretEntry
			NextToken  string
		}
		if err := s.secretsCall("ListSecrets", in, &out); err != nil {
			return all
		}
		all = append(all, out.SecretList...)
		if out.NextToken == "" {
			return all
		}
		token = out.NextToken
	}
}

func (s *account) secretSummaries() []secretSummary {
	var out []secretSummary
	for _, e := range s.secretEntries() {
		out = append(out, secretSummary{Name: e.Name, Versions: len(e.SecretVersionsToStages), Deleted: e.Deleted(), Changed: epochOf(e.LastChangedDate)})
	}
	return out
}

func (s *account) loadSecret(p *detailPage, _ *http.Request) error {
	var e secretEntry
	if err := s.secretsCall("DescribeSecret", map[string]string{"SecretId": p.Name}, &e); err != nil {
		return err
	}
	if e.Name != p.Name { // DescribeSecret also takes an ARN or a partial one
		return fmt.Errorf("secret %s does not exist", p.Name)
	}
	info := &secretInfo{Entry: e, Created: fromEpoch(e.CreatedDate), Changed: epochOf(e.LastChangedDate),
		Accessed: epochOf(e.LastAccessedDate), Deleted: epochOf(e.DeletedDate), Tags: map[string]string{}}
	for _, t := range e.Tags {
		info.Tags[t.Key] = t.Value
	}
	var versions struct{ Versions []secretVersion }
	if err := s.secretsCall("ListSecretVersionIds", map[string]any{"SecretId": e.ARN, "IncludeDeprecated": true, "MaxResults": 100}, &versions); err != nil {
		return err
	}
	slices.SortFunc(versions.Versions, func(a, b secretVersion) int { return int(b.CreatedDate*1000 - a.CreatedDate*1000) })
	q := strings.ToLower(p.F.Q)
	for _, v := range versions.Versions {
		if q == "" || strings.Contains(strings.ToLower(v.VersionId+" "+strings.Join(v.VersionStages, " ")), q) {
			info.Versions = append(info.Versions, v)
		}
	}
	p.Secret = info
	p.Summary = shown(len(info.Versions), len(versions.Versions), "version", "versions")
	return nil
}

func (s *account) registerUISecrets() {
	s.detail("secretsmanager", "secret", "Secrets Manager", s.loadSecret)
	sm := func(op string, do operation) {
		s.operation("secretsmanager", "secret", "Secrets Manager", s.loadSecret, op, do)
	}
	sm("put-value", func(p *detailPage, r *http.Request) (string, error) {
		value := r.FormValue("value")
		if value == "" {
			return "", errors.New("give the new value")
		}
		var out struct{ VersionId string } //nolint:revive // the wire name
		err := s.secretsCall("PutSecretValue", map[string]string{"SecretId": p.Name, "SecretString": value}, &out)
		return "Stored a new value as version " + out.VersionId + ", now AWSCURRENT.", err
	})
	sm("schedule-deletion", func(p *detailPage, r *http.Request) (string, error) {
		days := 30
		if v := formValue(r, "days"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return "", errors.New("the recovery window is a whole number of days")
			}
			days = n
		}
		return fmt.Sprintf("Scheduled the deletion in %d days; it can be restored until then.", days),
			s.secretsCall("DeleteSecret", map[string]any{"SecretId": p.Name, "RecoveryWindowInDays": days}, nil)
	})
	sm("restore", func(p *detailPage, _ *http.Request) (string, error) {
		return "Restored the secret.", s.secretsCall("RestoreSecret", map[string]string{"SecretId": p.Name}, nil)
	})
	s.control.HandleFunc("POST /_stratus/ui/secretsmanager/{name}/reveal", s.reveal(func(r *http.Request) revealed {
		in := map[string]string{"SecretId": r.PathValue("name")}
		if v := r.FormValue("version"); v != "" {
			in["VersionId"] = v
		}
		var out struct {
			SecretString string
			SecretBinary []byte
			VersionId    string //nolint:revive // the wire name
		}
		if err := s.secretsCall("GetSecretValue", in, &out); err != nil {
			return revealed{Error: err.Error()}
		}
		if out.SecretBinary != nil {
			return revealed{Value: base64.StdEncoding.EncodeToString(out.SecretBinary), Note: "Binary, shown as base64; version " + out.VersionId}
		}
		return revealed{Value: jsonText(out.SecretString), Note: "Version " + out.VersionId}
	}))
	s.control.HandleFunc("POST /_stratus/ui/create/secret", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		in := map[string]string{"Name": name, "SecretString": r.FormValue("value")}
		if d := formValue(r, "description"); d != "" {
			in["Description"] = d
		}
		return "Created secret " + name + ".", s.secretsCall("CreateSecret", in, nil)
	}))
	s.deleteResource("secretsmanager", func(_ *http.Request, name string) error {
		return s.secretsCall("DeleteSecret", map[string]any{"SecretId": name, "ForceDeleteWithoutRecovery": true}, nil)
	})
	s.registerUISSM()
}

// reveal serves a Reveal: an explicit request, from the panel only, for one
// value, shown where it was asked for and nowhere else.
func (s *account) reveal(get func(r *http.Request) revealed) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("HX-Request") != "true" {
			http.Error(w, "only the stratus UI may post here", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = uiTemplates.ExecuteTemplate(w, "revealed", get(r))
	}
}

// ---------- SSM Parameter Store ----------

type parameterMeta struct {
	Name, ARN, Type, KeyId, Description, Tier, DataType string //nolint:revive // the wire names
	LastModifiedDate                                    float64
	Version                                             int64
}

// Modified is when the parameter last changed.
func (m parameterMeta) Modified() time.Time { return fromEpoch(m.LastModifiedDate) }

// Secure tells whether the parameter's value is shown only on a Reveal.
func (m parameterMeta) Secure() bool { return m.Type == "SecureString" }

type parameterVersion struct {
	Version          int64
	Type, Value      string
	Labels           []string
	LastModifiedDate float64
	Description      string
}

// Modified is when the version was made.
func (v parameterVersion) Modified() time.Time { return fromEpoch(v.LastModifiedDate) }

// Secure tells whether the version's value is shown only on a Reveal.
func (v parameterVersion) Secure() bool { return v.Type == "SecureString" }

type parameterRow struct {
	parameterMeta
	History []parameterVersion // newest first
	// Value is the latest value; empty for a SecureString, whose value is
	// shown only on a Reveal.
	Value  string
	Labels []string // of the latest version
}

type pathSummary struct {
	Path               string
	Parameters, Secure int
	Changed            time.Time
}

type pathInfo struct {
	Path       string
	Parameters []parameterRow
}

// parameterPath is the group of the overview a parameter is in: its first
// path segment, "/app" for /app/db/host, or "/" for a name with none.
func parameterPath(name string) string {
	if !strings.HasPrefix(name, "/") {
		return "/"
	}
	first, _, nested := strings.Cut(name[1:], "/")
	if !nested {
		return "/"
	}
	return "/" + first
}

func (s *account) ssmCall(action string, in, out any) error {
	return s.callJSONOut(ssmTarget+action, smJSON, in, out)
}

func (s *account) parameters() []parameterMeta {
	var all []parameterMeta
	token := ""
	for {
		in := map[string]any{"MaxResults": 50}
		if token != "" {
			in["NextToken"] = token
		}
		var out struct {
			Parameters []parameterMeta
			NextToken  string
		}
		if err := s.ssmCall("DescribeParameters", in, &out); err != nil {
			return all
		}
		all = append(all, out.Parameters...)
		if out.NextToken == "" {
			return all
		}
		token = out.NextToken
	}
}

func (s *account) pathSummaries() []pathSummary {
	var out []pathSummary
	index := map[string]int{}
	for _, p := range s.parameters() {
		path := parameterPath(p.Name)
		i, ok := index[path]
		if !ok {
			i = len(out)
			index[path] = i
			out = append(out, pathSummary{Path: path})
		}
		out[i].Parameters++
		if p.Secure() {
			out[i].Secure++
		}
		if m := p.Modified(); m.After(out[i].Changed) {
			out[i].Changed = m
		}
	}
	slices.SortFunc(out, func(a, b pathSummary) int { return strings.Compare(a.Path, b.Path) })
	return out
}

func (s *account) history(name string) ([]parameterVersion, error) {
	var all []parameterVersion
	token := ""
	for {
		in := map[string]any{"Name": name, "MaxResults": 50}
		if token != "" {
			in["NextToken"] = token
		}
		var out struct {
			Parameters []parameterVersion
			NextToken  string
		}
		if err := s.ssmCall("GetParameterHistory", in, &out); err != nil {
			return nil, err
		}
		all = append(all, out.Parameters...)
		if out.NextToken == "" {
			break
		}
		token = out.NextToken
	}
	slices.Reverse(all)
	for i := range all {
		if all[i].Secure() {
			all[i].Value = "" // only a Reveal shows it
		}
	}
	return all, nil
}

func (s *account) loadPath(p *detailPage, _ *http.Request) error {
	info := &pathInfo{Path: p.Name}
	q := strings.ToLower(p.F.Q)
	total := 0
	for _, m := range s.parameters() {
		if parameterPath(m.Name) != p.Name {
			continue
		}
		total++
		if (p.F.Prefix != "" && !strings.HasPrefix(m.Name, p.F.Prefix)) || (q != "" && !strings.Contains(strings.ToLower(m.Name), q)) {
			continue
		}
		row := parameterRow{parameterMeta: m}
		h, err := s.history(m.Name)
		if err != nil {
			continue // deleted since it was listed
		}
		row.History = h
		if len(h) > 0 {
			row.Value, row.Labels = h[0].Value, h[0].Labels
		}
		info.Parameters = append(info.Parameters, row)
	}
	if total == 0 {
		return fmt.Errorf("no parameter is under %s", p.Name)
	}
	p.Path = info
	p.Summary = shown(len(info.Parameters), total, "parameter", "parameters")
	return nil
}

// inPath checks that a parameter a change names is one of the page's.
func inPath(path, name string) error {
	if name == "" || parameterPath(name) != path {
		return errors.New("that parameter is not under " + path)
	}
	return nil
}

func (s *account) registerUISSM() {
	s.detail("ssm", "path", "SSM", s.loadPath)
	op := func(name string, do operation) { s.operation("ssm", "path", "SSM", s.loadPath, name, do) }
	op("put", func(p *detailPage, r *http.Request) (string, error) {
		name := formValue(r, "parameter")
		if err := inPath(p.Name, name); err != nil {
			return "", err
		}
		return s.putParameter(name, r)
	})
	op("delete", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("parameter")
		if err := inPath(p.Name, name); err != nil {
			return "", err
		}
		return "Deleted " + name + ".", s.ssmCall("DeleteParameter", map[string]string{"Name": name}, nil)
	})
	s.control.HandleFunc("POST /_stratus/ui/ssm/{name}/reveal", s.reveal(func(r *http.Request) revealed {
		name := r.FormValue("parameter")
		if err := inPath(r.PathValue("name"), name); err != nil {
			return revealed{Error: err.Error()}
		}
		ref := name
		if v := r.FormValue("version"); v != "" {
			ref += ":" + v
		}
		var out struct{ Parameter struct{ Value string } }
		if err := s.ssmCall("GetParameter", map[string]any{"Name": ref, "WithDecryption": true}, &out); err != nil {
			return revealed{Error: err.Error()}
		}
		return revealed{Value: out.Parameter.Value}
	}))
	s.control.HandleFunc("POST /_stratus/ui/create/parameter", s.uiAction(func(r *http.Request) (string, error) {
		return s.putParameter(formValue(r, "parameter"), r)
	}))
	s.deleteResource("ssm", func(_ *http.Request, path string) error {
		var names []string
		for _, m := range s.parameters() {
			if parameterPath(m.Name) == path {
				names = append(names, m.Name)
			}
		}
		if len(names) == 0 {
			return errors.New("no parameter is under " + path)
		}
		for len(names) > 0 { // DeleteParameters takes ten at a time
			n := min(10, len(names))
			if err := s.ssmCall("DeleteParameters", map[string]any{"Names": names[:n]}, nil); err != nil {
				return err
			}
			names = names[n:]
		}
		return nil
	})
}

// putParameter stores a new version of a parameter, or creates it.
func (s *account) putParameter(name string, r *http.Request) (string, error) {
	in := map[string]any{"Name": name, "Value": r.FormValue("value"), "Overwrite": true}
	if t := formValue(r, "type"); t != "" {
		in["Type"] = t
	}
	if d := formValue(r, "description"); d != "" {
		in["Description"] = d
	}
	var out struct{ Version int64 }
	if err := s.ssmCall("PutParameter", in, &out); err != nil {
		return "", err
	}
	return fmt.Sprintf("Stored %s, version %d.", name, out.Version), nil
}

// revealURL is where a Reveal of an SSM parameter's version posts.
func revealURL(base, parameter string, version int64) string {
	q := url.Values{"parameter": {parameter}}
	if version > 0 {
		q.Set("version", strconv.FormatInt(version, 10))
	}
	return base + "/reveal?" + q.Encode()
}

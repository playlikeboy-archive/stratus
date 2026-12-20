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

	"github.com/stratus-emulator/stratus/internal/lambda"
)

// Lambda functions in the panel: a card per function, and a page with its
// configuration, versions, aliases and event source mappings, which invokes
// it. Everything goes through the Lambda REST API, as a client's call would.

// lambdaPath is the Lambda REST API's path for functions.
const lambdaPath = "/2015-03-31/functions"

// functionConfig is the part of a FunctionConfiguration the panel shows.
type functionConfig struct {
	FunctionName, FunctionArn, Runtime, Role, Handler, Description string //nolint:revive // the wire names
	Version, LastModified, PackageType, CodeSha256                 string
	Timeout, MemorySize                                            int
	CodeSize                                                       int64
	Environment                                                    *struct{ Variables map[string]string }
	Architectures                                                  []string
}

type functionSummary struct {
	Name, Mode, Runtime string
	Timeout             int
	Mappings, Failing   int
}

type functionInfo struct {
	Config    functionConfig
	Mode      string // "endpoint", "native" or "stored"
	Endpoint  string
	Tags      map[string]string
	Versions  []functionConfig
	Aliases   []aliasRow
	Mappings  []mappingRow
	Qualifier []string // what an invocation can name: $LATEST, versions, aliases
}

type aliasRow struct {
	Name, FunctionVersion, Description string
}

type mappingRow struct {
	UUID, EventSourceArn, State, LastProcessingResult string
	BatchSize                                         int
	Source, SourceLink                                string
}

// Failed tells whether the mapping's last batch failed.
func (m mappingRow) Failed() bool { return strings.HasPrefix(m.LastProcessingResult, "PROBLEM") }

// invokeResult is what an invocation from the panel returned.
type invokeResult struct {
	Name, Qualifier, Version string
	FunctionError            string
	Payload, Log, Error      string
	Took                     string
}

func functionMode(c functionConfig, tags map[string]string) (mode, endpoint string) {
	switch {
	case tags[lambda.EndpointTag] != "":
		return "endpoint", tags[lambda.EndpointTag]
	case c.PackageType != "Image" && strings.HasPrefix(c.Runtime, "provided"):
		return "native", ""
	}
	return "stored", ""
}

// functions lists the emulator's functions, as ListFunctions does.
func (s *account) functions() []functionConfig {
	var all []functionConfig
	marker := ""
	for {
		var out struct {
			Functions  []functionConfig
			NextMarker string
		}
		target := lambdaPath + "?MaxItems=1000"
		if marker != "" {
			target += "&Marker=" + url.QueryEscape(marker)
		}
		if err := s.callRESTOut("lambda", http.MethodGet, target, nil, &out); err != nil {
			return all
		}
		all = append(all, out.Functions...)
		if out.NextMarker == "" {
			return all
		}
		marker = out.NextMarker
	}
}

// functionNames lists the emulator's Lambda functions.
func (s *account) functionNames() []string {
	var names []string
	for _, f := range s.functions() {
		names = append(names, f.FunctionName)
	}
	return names
}

func (s *account) mappings(function string) ([]mappingRow, error) {
	var out struct{ EventSourceMappings []mappingRow }
	err := s.callRESTOut("lambda", http.MethodGet, "/2015-03-31/event-source-mappings?MaxItems=1000&FunctionName="+url.QueryEscape(function), nil, &out)
	for i := range out.EventSourceMappings {
		m := &out.EventSourceMappings[i]
		m.Source, m.SourceLink = s.sourceOf(m.EventSourceArn)
	}
	return out.EventSourceMappings, err
}

// sourceOf names the queue, stream or table an ARN is, with its page.
func (s *account) sourceOf(arn string) (name, link string) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) < 6 {
		return arn, ""
	}
	switch parts[2] {
	case "sqs":
		return "queue " + parts[5], "/_stratus/ui/sqs/" + url.PathEscape(parts[5])
	case "kinesis":
		name := strings.TrimPrefix(parts[5], "stream/")
		return "stream " + name, "/_stratus/ui/kinesis/" + url.PathEscape(name)
	case "dynamodb":
		table, _, _ := strings.Cut(strings.TrimPrefix(parts[5], "table/"), "/")
		return "table " + table + " (stream)", "/_stratus/ui/dynamodb/" + url.PathEscape(table)
	}
	return arn, ""
}

func (s *account) functionSummaries() []functionSummary {
	var out []functionSummary
	for _, f := range s.functions() {
		var tags struct{ Tags map[string]string }
		_ = s.callRESTOut("lambda", http.MethodGet, "/2017-03-31/tags/"+url.PathEscape(f.FunctionArn), nil, &tags)
		mode, _ := functionMode(f, tags.Tags)
		sum := functionSummary{Name: f.FunctionName, Mode: mode, Runtime: f.Runtime, Timeout: f.Timeout}
		maps, _ := s.mappings(f.FunctionName)
		sum.Mappings = len(maps)
		for _, m := range maps {
			if m.Failed() {
				sum.Failing++
			}
		}
		out = append(out, sum)
	}
	return out
}

func (s *account) loadFunction(p *detailPage, _ *http.Request) error {
	fn := lambdaPath + "/" + url.PathEscape(p.Name)
	var got struct {
		Configuration functionConfig
		Tags          map[string]string
	}
	if err := s.callRESTOut("lambda", http.MethodGet, fn, nil, &got); err != nil {
		return err
	}
	info := &functionInfo{Config: got.Configuration, Tags: got.Tags}
	info.Mode, info.Endpoint = functionMode(got.Configuration, got.Tags)
	delete(info.Tags, lambda.EndpointTag)
	var versions struct{ Versions []functionConfig }
	if err := s.callRESTOut("lambda", http.MethodGet, fn+"/versions?MaxItems=1000", nil, &versions); err != nil {
		return err
	}
	info.Qualifier = []string{"$LATEST"}
	for _, v := range versions.Versions {
		if v.Version != "$LATEST" {
			info.Versions = append(info.Versions, v)
			info.Qualifier = append(info.Qualifier, v.Version)
		}
	}
	var aliases struct{ Aliases []aliasRow }
	if err := s.callRESTOut("lambda", http.MethodGet, fn+"/aliases?MaxItems=1000", nil, &aliases); err != nil {
		return err
	}
	info.Aliases = aliases.Aliases
	for _, a := range aliases.Aliases {
		info.Qualifier = append(info.Qualifier, a.Name)
	}
	all, err := s.mappings(p.Name)
	if err != nil {
		return err
	}
	q := strings.ToLower(p.F.Q)
	for _, m := range all {
		if (p.F.Status == "" || m.State == p.F.Status) && (q == "" || strings.Contains(strings.ToLower(m.EventSourceArn), q)) {
			info.Mappings = append(info.Mappings, m)
		}
	}
	p.Function = info
	p.Summary = shown(len(info.Mappings), len(info.Mappings), "event source mapping", "event source mappings")
	return nil
}

func (s *account) registerUILambda() {
	s.detail("lambda", "function", "Lambda", s.loadFunction)
	f := func(op string, do operation) { s.operation("lambda", "function", "Lambda", s.loadFunction, op, do) }
	mapping := func(p *detailPage, r *http.Request) (string, error) {
		uuid := r.FormValue("uuid")
		maps, err := s.mappings(p.Name)
		if err != nil {
			return "", err
		}
		if !slices.ContainsFunc(maps, func(m mappingRow) bool { return m.UUID == uuid }) {
			return "", errors.New("that event source mapping is not one of this function's")
		}
		return uuid, nil
	}
	f("mapping-state", func(p *detailPage, r *http.Request) (string, error) {
		uuid, err := mapping(p, r)
		if err != nil {
			return "", err
		}
		enable := r.FormValue("enabled") == "true"
		word := "Disabled"
		if enable {
			word = "Enabled"
		}
		return word + " the event source mapping.", s.callRESTOut("lambda", http.MethodPut,
			"/2015-03-31/event-source-mappings/"+url.PathEscape(uuid), map[string]bool{"Enabled": enable}, nil)
	})
	f("mapping-delete", func(p *detailPage, r *http.Request) (string, error) {
		uuid, err := mapping(p, r)
		if err != nil {
			return "", err
		}
		return "Deleted the event source mapping.", s.callRESTOut("lambda", http.MethodDelete,
			"/2015-03-31/event-source-mappings/"+url.PathEscape(uuid), nil, nil)
	})
	f("publish", func(p *detailPage, r *http.Request) (string, error) {
		var out functionConfig
		err := s.callRESTOut("lambda", http.MethodPost, lambdaPath+"/"+url.PathEscape(p.Name)+"/versions",
			map[string]string{"Description": formValue(r, "description")}, &out)
		return "Published version " + out.Version + ".", err
	})
	f("alias", func(p *detailPage, r *http.Request) (string, error) {
		name, version := formValue(r, "alias"), formValue(r, "version")
		return "Alias " + name + " now points at version " + version + ".", s.putAlias(p.Name, name, version)
	})
	s.control.HandleFunc("POST /_stratus/ui/lambda/{name}/invoke", s.handleUIInvoke)
	s.control.HandleFunc("POST /_stratus/ui/create/function", s.uiAction(s.createFunction))
	s.deleteResource("lambda", func(_ *http.Request, name string) error {
		return s.callRESTOut("lambda", http.MethodDelete, lambdaPath+"/"+url.PathEscape(name), nil, nil)
	})
}

// putAlias creates an alias, or points the alias of that name at version.
func (s *account) putAlias(function, name, version string) error {
	if name == "" || version == "" {
		return errors.New("name the alias and the version it points at")
	}
	base := lambdaPath + "/" + url.PathEscape(function) + "/aliases"
	err := s.callRESTOut("lambda", http.MethodGet, base+"/"+url.PathEscape(name), nil, nil)
	if err != nil {
		return s.callRESTOut("lambda", http.MethodPost, base, map[string]string{"Name": name, "FunctionVersion": version}, nil)
	}
	return s.callRESTOut("lambda", http.MethodPut, base+"/"+url.PathEscape(name), map[string]string{"FunctionVersion": version}, nil)
}

func (s *account) createFunction(r *http.Request) (string, error) {
	name, endpoint := formValue(r, "name"), formValue(r, "endpoint")
	if endpoint == "" {
		return "", errors.New("give the function's endpoint: an HTTP server speaking the Runtime Interface Emulator protocol")
	}
	in := map[string]any{
		"FunctionName": name, "Role": "arn:aws:iam::" + s.identity.Account + ":role/stratus-lambda", "PackageType": "Image",
		"Code": map[string]string{"ImageUri": "stratus/endpoint:latest"}, "Tags": map[string]string{lambda.EndpointTag: endpoint},
	}
	if v := formValue(r, "timeout"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return "", errors.New("the timeout must be a whole number of seconds")
		}
		in["Timeout"] = n
	}
	env, err := keyValueLines(r.FormValue("environment"))
	if err != nil {
		return "", errors.New("write each variable as NAME=value, one per line")
	}
	if len(env) > 0 {
		in["Environment"] = map[string]any{"Variables": env}
	}
	return "Created function " + name + ".", s.callRESTOut("lambda", http.MethodPost, lambdaPath, in, nil)
}

// handleUIInvoke invokes a function and answers with what it returned, its
// error and its log tail. The answer goes next to the form, not into the
// polled data, so that it stays until the next invocation.
func (s *account) handleUIInvoke(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("HX-Request") != "true" {
		http.Error(w, "only the stratus UI may post here", http.StatusForbidden)
		return
	}
	name := r.PathValue("name")
	res := invokeResult{Name: name, Qualifier: formValue(r, "qualifier")}
	payload := orEmptyObject(r.FormValue("payload"))
	target := lambdaPath + "/" + url.PathEscape(name) + "/invocations"
	if res.Qualifier != "" && res.Qualifier != "$LATEST" {
		target += "?Qualifier=" + url.QueryEscape(res.Qualifier)
	}
	started := time.Now()
	rec, err := s.callRESTRaw("lambda", http.MethodPost, target, []byte(payload), http.Header{"X-Amz-Log-Type": {"Tail"}})
	res.Took = fmt.Sprintf("%d ms", time.Since(started).Milliseconds())
	if err != nil {
		res.Error = err.Error()
	} else {
		res.Payload = rec.body.String()
		res.FunctionError = rec.header.Get("X-Amz-Function-Error")
		res.Version = rec.header.Get("X-Amz-Executed-Version")
		if logs, err := base64.StdEncoding.DecodeString(rec.header.Get("X-Amz-Log-Result")); err == nil {
			res.Log = string(logs)
		}
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = uiTemplates.ExecuteTemplate(w, "invoke-result", res)
}

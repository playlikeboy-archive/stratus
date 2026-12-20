package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/scheduler"
)

// EventBridge buses and Scheduler schedule groups in the panel. A bus's page
// holds its rules and their targets; a group's page holds its schedules.
// Changes go through the EventBridge and Scheduler APIs.

const eventsJSON = "application/x-amz-json-1.1"

type busSummary struct {
	Name                     string
	Rules, Disabled, Targets int
	Scheduled                int
}

type busInfo struct {
	Info    events.BusInfo
	Tags    map[string]string
	Default bool
	Rules   []ruleRow
	Targets []choice // what a rule can deliver to
}

type ruleRow struct {
	events.RuleInfo
	Targets  []targetRow
	NextFire time.Time
}

// Enabled tells whether the rule delivers events.
func (r ruleRow) Enabled() bool { return r.State != "DISABLED" }

type targetRow struct {
	events.Target
	Name, Link string // the emulator's resource it names, and its page
}

// eventResult is what putting a test event on a bus did.
type eventResult struct {
	EventID, Error string
	Event          string
	Matched        []ruleRow
	Unmatched      []string
}

type groupSummary struct {
	Name                       string
	Schedules, Enabled, Paused int
}

type groupInfo struct {
	Info      scheduler.GroupInfo
	Default   bool
	Tags      map[string]string
	Schedules []scheduleRow
	Targets   []choice
}

type scheduleRow struct {
	scheduler.ScheduleInfo
	TargetName, TargetLink string
}

func (s *account) busSummaries() []busSummary {
	var out []busSummary
	for _, b := range s.targets.EventBridge.ListEventBuses("") {
		rules, err := s.targets.EventBridge.ListRules(b.Name, "")
		if err != nil {
			continue
		}
		sum := busSummary{Name: b.Name, Rules: len(rules)}
		for _, r := range rules {
			if r.State == "DISABLED" {
				sum.Disabled++
			}
			if r.ScheduleExpression != "" {
				sum.Scheduled++
			}
			targets, _ := s.targets.EventBridge.Targets(b.Name, r.Name)
			sum.Targets += len(targets)
		}
		out = append(out, sum)
	}
	return out
}

// resourceOf names the emulator's resource an ARN is, with its panel page.
func (s *account) resourceOf(arn string) (name, link string) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) < 6 {
		return "", ""
	}
	res := parts[5]
	switch parts[2] {
	case "sqs":
		return "queue " + res, "/_stratus/ui/sqs/" + url.PathEscape(res)
	case "sns":
		return "topic " + res, "/_stratus/ui/sns/" + url.PathEscape(res)
	case "states":
		name := strings.TrimPrefix(res, "stateMachine:")
		name, _, _ = strings.Cut(name, ":")
		return "state machine " + name, "/_stratus/ui/states/" + url.PathEscape(name)
	case "kinesis":
		name := strings.TrimPrefix(res, "stream/")
		return "stream " + name, "/_stratus/ui/kinesis/" + url.PathEscape(name)
	case "lambda":
		name := strings.TrimPrefix(res, "function:")
		name, _, _ = strings.Cut(name, ":")
		return "function " + name, "/_stratus/ui/lambda/" + url.PathEscape(name)
	case "events":
		name := strings.TrimPrefix(res, "event-bus/")
		return "bus " + name, "/_stratus/ui/events/" + url.PathEscape(name)
	}
	return "", ""
}

// targetChoices are the resources a rule or schedule can deliver to, by ARN.
// templated keeps the kinds a Scheduler templated target takes.
func (s *account) targetChoices(templated bool) []choice {
	var out []choice
	for _, q := range s.queueSummaries() {
		out = append(out, choice{s.identity.ARN("sqs", q.Name), "SQS queue · " + q.Name})
	}
	for _, t := range s.topicNames() {
		out = append(out, choice{s.targets.SNS.TopicARN(t), "SNS topic · " + t})
	}
	for _, m := range s.targets.SFN.StateMachines() {
		out = append(out, choice{s.targets.SFN.StateMachineARN(m.Name), "State machine · " + m.Name})
	}
	for _, f := range s.functionNames() {
		out = append(out, choice{s.targets.Lambda.FunctionARN(f), "Lambda function · " + f})
	}
	if templated {
		return out
	}
	for _, st := range s.targets.Kinesis.Streams() {
		out = append(out, choice{s.identity.ARN("kinesis", "stream/"+st.Name), "Kinesis stream · " + st.Name})
	}
	for _, b := range s.targets.EventBridge.ListEventBuses("") {
		out = append(out, choice{b.Arn, "Event bus · " + b.Name})
	}
	return out
}

func (s *account) loadBus(p *detailPage, _ *http.Request) error {
	bus := s.targets.EventBridge
	b, err := bus.DescribeEventBus(p.Name)
	if err != nil {
		return err
	}
	info := &busInfo{Info: b, Default: b.Name == events.DefaultBus, Targets: s.targetChoices(false)}
	info.Tags, _ = bus.Tags(b.Arn)
	rules, err := bus.ListRules(p.Name, "")
	if err != nil {
		return err
	}
	q := strings.ToLower(p.F.Q)
	for _, r := range rules {
		if q != "" && !strings.Contains(strings.ToLower(r.Name), q) {
			continue
		}
		if p.F.Status != "" && (p.F.Status == "DISABLED") != (r.State == "DISABLED") {
			continue
		}
		info.Rules = append(info.Rules, s.ruleRow(p.Name, r))
	}
	p.Bus = info
	p.Summary = shown(len(info.Rules), len(info.Rules), "rule", "rules")
	return nil
}

func (s *account) ruleRow(bus string, r events.RuleInfo) ruleRow {
	row := ruleRow{RuleInfo: r}
	if r.ScheduleExpression != "" && r.State != "DISABLED" && bus == events.DefaultBus {
		row.NextFire = s.targets.EventBridge.NextFire(r.Name)
	}
	targets, _ := s.targets.EventBridge.Targets(bus, r.Name)
	for _, t := range targets {
		name, link := s.resourceOf(t.Arn)
		row.Targets = append(row.Targets, targetRow{Target: t, Name: name, Link: link})
	}
	return row
}

func (s *account) eventsCall(action string, in, out any) error {
	return s.callJSONOut("AWSEvents."+action, eventsJSON, in, out)
}

func (s *account) registerUIEvents() {
	s.detail("events", "bus", "EventBridge", s.loadBus)
	b := func(op string, do operation) { s.operation("events", "bus", "EventBridge", s.loadBus, op, do) }
	b("put-rule", func(p *detailPage, r *http.Request) (string, error) {
		name := formValue(r, "rule")
		in := map[string]string{"Name": name, "EventBusName": p.Name, "State": formValue(r, "state"),
			"Description": formValue(r, "description")}
		if v := formValue(r, "pattern"); v != "" {
			in["EventPattern"] = v
		}
		if v := formValue(r, "schedule"); v != "" {
			in["ScheduleExpression"] = v
		}
		return "Saved rule " + name + ".", s.eventsCall("PutRule", in, nil)
	})
	b("rule-state", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("rule")
		action, word := "DisableRule", "Disabled"
		if r.FormValue("enabled") == "true" {
			action, word = "EnableRule", "Enabled"
		}
		return word + " rule " + name + ".", s.eventsCall(action, map[string]string{"Name": name, "EventBusName": p.Name}, nil)
	})
	b("delete-rule", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("rule")
		targets, err := s.targets.EventBridge.Targets(p.Name, name)
		if err != nil {
			return "", err
		}
		if len(targets) > 0 { // EventBridge deletes only a rule without targets
			ids := make([]string, len(targets))
			for i, t := range targets {
				ids[i] = t.ID
			}
			if err := s.removeTargets(p.Name, name, ids); err != nil {
				return "", err
			}
		}
		return "Deleted rule " + name + ".", s.eventsCall("DeleteRule", map[string]string{"Name": name, "EventBusName": p.Name}, nil)
	})
	b("add-target", s.opAddTarget)
	b("remove-target", func(p *detailPage, r *http.Request) (string, error) {
		rule, id := r.FormValue("rule"), r.FormValue("id")
		return "Removed target " + id + " from " + rule + ".", s.removeTargets(p.Name, rule, []string{id})
	})
	b("fire", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("rule")
		if p.Name != events.DefaultBus || !s.targets.EventBridge.FireRule(name) {
			return "", errors.New("only an enabled scheduled rule of the default bus can be fired")
		}
		return "Fired " + name + " now: its targets got a Scheduled Event.", nil
	})
	s.control.HandleFunc("POST /_stratus/ui/events/{name}/put-event", s.handleUIPutEvent)
	s.control.HandleFunc("POST /_stratus/ui/create/bus", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		in := map[string]string{"Name": name}
		if d := formValue(r, "description"); d != "" {
			in["Description"] = d
		}
		return "Created bus " + name + ".", s.eventsCall("CreateEventBus", in, nil)
	}))
	s.deleteResource("events", func(_ *http.Request, name string) error {
		if _, err := s.targets.EventBridge.DescribeEventBus(name); err != nil {
			return err
		}
		return s.eventsCall("DeleteEventBus", map[string]string{"Name": name}, nil)
	})
	s.registerUIScheduler()
}

func (s *account) removeTargets(bus, rule string, ids []string) error {
	var out struct{ FailedEntryCount int }
	err := s.eventsCall("RemoveTargets", map[string]any{"Rule": rule, "EventBusName": bus, "Ids": ids}, &out)
	if err == nil && out.FailedEntryCount > 0 {
		err = errors.New("the target could not be removed")
	}
	return err
}

func (s *account) opAddTarget(p *detailPage, r *http.Request) (string, error) {
	rule, arn := r.FormValue("rule"), formValue(r, "target")
	if arn == "" {
		return "", errors.New("choose where the rule delivers")
	}
	id := formValue(r, "id")
	if id == "" {
		id = lastARNPart(strings.ReplaceAll(arn, "/", ":"))
	}
	t := map[string]any{"Id": id, "Arn": arn}
	if v := formValue(r, "input_path"); v != "" {
		t["InputPath"] = v
	}
	if v := formValue(r, "input"); v != "" {
		t["Input"] = v
	}
	if v := formValue(r, "group"); v != "" {
		t["SqsParameters"] = map[string]string{"MessageGroupId": v}
	}
	if strings.Contains(arn, ":kinesis:") {
		t["KinesisParameters"] = map[string]string{"PartitionKeyPath": "$.id"}
	}
	var out struct {
		FailedEntryCount int
		FailedEntries    []struct{ ErrorCode, ErrorMessage string }
	}
	if err := s.eventsCall("PutTargets", map[string]any{"Rule": rule, "EventBusName": p.Name, "Targets": []any{t}}, &out); err != nil {
		return "", err
	}
	if out.FailedEntryCount > 0 && len(out.FailedEntries) > 0 {
		return "", errors.New(out.FailedEntries[0].ErrorCode + ": " + out.FailedEntries[0].ErrorMessage)
	}
	return "Added target " + id + " to " + rule + ".", nil
}

// handleUIPutEvent puts an event on a bus and answers with the rules its
// pattern matched, which TestEventPattern tells, next to the form.
func (s *account) handleUIPutEvent(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("HX-Request") != "true" {
		http.Error(w, "only the stratus UI may post here", http.StatusForbidden)
		return
	}
	bus := r.PathValue("name")
	res := s.putTestEvent(bus, formValue(r, "source"), formValue(r, "detail_type"), orEmptyObject(r.FormValue("detail")))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = uiTemplates.ExecuteTemplate(w, "event-result", res)
}

func (s *account) putTestEvent(bus, source, detailType, detail string) eventResult {
	var res eventResult
	var out struct {
		FailedEntryCount int
		Entries          []struct{ EventId, ErrorCode, ErrorMessage string } //nolint:revive // the wire name
	}
	err := s.eventsCall("PutEvents", map[string]any{"Entries": []map[string]string{{
		"Source": source, "DetailType": detailType, "Detail": detail, "EventBusName": bus,
	}}}, &out)
	switch {
	case err != nil:
		res.Error = err.Error()
		return res
	case len(out.Entries) == 1 && out.Entries[0].ErrorCode != "":
		res.Error = out.Entries[0].ErrorCode + ": " + out.Entries[0].ErrorMessage
		return res
	case len(out.Entries) == 1:
		res.EventID = out.Entries[0].EventId
	}
	// The event as the rules saw it, to test each pattern against.
	var detailDoc json.RawMessage = []byte(detail)
	event, _ := json.Marshal(map[string]any{
		"version": "0", "id": res.EventID, "detail-type": detailType, "source": source,
		"account": s.identity.Account, "time": time.Now().UTC().Format("2006-01-02T15:04:05Z"),
		"region": s.identity.Region, "resources": []string{}, "detail": detailDoc,
	})
	res.Event = string(event)
	rules, _ := s.targets.EventBridge.ListRules(bus, "")
	for _, rule := range rules {
		if rule.EventPattern == "" {
			continue
		}
		var match struct{ Result bool }
		if err := s.eventsCall("TestEventPattern", map[string]string{"Event": res.Event, "EventPattern": rule.EventPattern}, &match); err == nil && match.Result {
			res.Matched = append(res.Matched, s.ruleRow(bus, rule))
		} else {
			res.Unmatched = append(res.Unmatched, rule.Name)
		}
	}
	return res
}

// ---------- EventBridge Scheduler ----------

func (s *account) groupSummaries() []groupSummary {
	var out []groupSummary
	for _, g := range s.schedules.ListScheduleGroups("") {
		sum := groupSummary{Name: g.Name}
		all, _ := s.schedules.ListSchedules(g.Name, "", "")
		sum.Schedules = len(all)
		for _, sc := range all {
			if sc.Spec.State == "DISABLED" {
				sum.Paused++
			} else {
				sum.Enabled++
			}
		}
		out = append(out, sum)
	}
	return out
}

func (s *account) groupNames() []string {
	var names []string
	for _, g := range s.schedules.ListScheduleGroups("") {
		names = append(names, g.Name)
	}
	return names
}

func (s *account) loadGroup(p *detailPage, _ *http.Request) error {
	g, err := s.schedules.GetScheduleGroup(p.Name)
	if err != nil {
		return err
	}
	info := &groupInfo{Info: g, Default: g.Name == scheduler.DefaultGroup, Targets: s.targetChoices(true)}
	info.Tags, _ = s.schedules.Tags(g.Arn)
	all, err := s.schedules.ListSchedules(g.Name, "", p.F.Status)
	if err != nil {
		return err
	}
	q := strings.ToLower(p.F.Q)
	for _, sc := range all {
		if q != "" && !strings.Contains(strings.ToLower(sc.Name), q) {
			continue
		}
		row := scheduleRow{ScheduleInfo: sc}
		row.TargetName, row.TargetLink = s.resourceOf(sc.Spec.Target.Arn)
		info.Schedules = append(info.Schedules, row)
	}
	p.Group = info
	p.Summary = shown(len(info.Schedules), len(info.Schedules), "schedule", "schedules")
	return nil
}

func (s *account) registerUIScheduler() {
	s.detail("scheduler", "group", "Scheduler", s.loadGroup)
	g := func(op string, do operation) { s.operation("scheduler", "group", "Scheduler", s.loadGroup, op, do) }
	g("create-schedule", func(p *detailPage, r *http.Request) (string, error) {
		return s.createSchedule(p.Name, r)
	})
	g("schedule-state", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("schedule")
		sc, err := s.schedules.GetSchedule(name, p.Name)
		if err != nil {
			return "", err
		}
		spec := sc.Spec
		spec.State = "DISABLED"
		if r.FormValue("enabled") == "true" {
			spec.State = "ENABLED"
		}
		return humanEnum(spec.State) + " schedule " + name + ".", s.putSchedule(http.MethodPut, name, p.Name, spec)
	})
	g("delete-schedule", func(p *detailPage, r *http.Request) (string, error) {
		name := r.FormValue("schedule")
		return "Deleted schedule " + name + ".", s.callRESTOut("scheduler", http.MethodDelete,
			"/schedules/"+url.PathEscape(name)+"?groupName="+url.QueryEscape(p.Name), nil, nil)
	})
	s.control.HandleFunc("POST /_stratus/ui/create/schedule", s.uiAction(func(r *http.Request) (string, error) {
		group := formValue(r, "group")
		if group == "" {
			group = scheduler.DefaultGroup
		}
		return s.createSchedule(group, r)
	}))
	s.control.HandleFunc("POST /_stratus/ui/create/schedule-group", s.uiAction(func(r *http.Request) (string, error) {
		name := formValue(r, "name")
		return "Created schedule group " + name + ".", s.callRESTOut("scheduler", http.MethodPost, "/schedule-groups/"+url.PathEscape(name), map[string]any{}, nil)
	}))
	s.deleteResource("scheduler", func(_ *http.Request, name string) error {
		if _, err := s.schedules.GetScheduleGroup(name); err != nil {
			return err
		}
		return s.callRESTOut("scheduler", http.MethodDelete, "/schedule-groups/"+url.PathEscape(name), nil, nil)
	})
}

// createSchedule creates a schedule with a templated target: a queue gets
// the input as a message, a topic publishes it, a state machine starts with
// it and a function is invoked with it.
func (s *account) createSchedule(group string, r *http.Request) (string, error) {
	name, arn := formValue(r, "schedule"), formValue(r, "target")
	if arn == "" {
		return "", errors.New("choose the schedule's target")
	}
	spec := scheduler.Spec{
		ScheduleExpression: formValue(r, "expression"), ScheduleExpressionTimezone: formValue(r, "timezone"),
		State: "ENABLED", Description: formValue(r, "description"),
		FlexibleTimeWindow: scheduler.FlexibleTimeWindow{Mode: "OFF"},
		Target: scheduler.Target{
			Arn: arn, RoleArn: "arn:aws:iam::" + s.identity.Account + ":role/stratus-scheduler", Input: strings.TrimSpace(r.FormValue("input")),
		},
	}
	if r.FormValue("disabled") != "" {
		spec.State = "DISABLED"
	}
	if r.FormValue("delete_after") != "" {
		spec.ActionAfterCompletion = "DELETE"
	}
	if v := formValue(r, "group_id"); v != "" {
		spec.Target.SqsParameters = &scheduler.SqsParameters{MessageGroupID: v}
	}
	return fmt.Sprintf("Created schedule %s in %s.", name, group), s.putSchedule(http.MethodPost, name, group, spec)
}

func (s *account) putSchedule(method, name, group string, spec scheduler.Spec) error {
	in := map[string]any{
		"GroupName": group, "ScheduleExpression": spec.ScheduleExpression, "State": spec.State,
		"FlexibleTimeWindow": spec.FlexibleTimeWindow, "Target": spec.Target, "Description": spec.Description,
	}
	if spec.ScheduleExpressionTimezone != "" {
		in["ScheduleExpressionTimezone"] = spec.ScheduleExpressionTimezone
	}
	if spec.ActionAfterCompletion != "" {
		in["ActionAfterCompletion"] = spec.ActionAfterCompletion
	}
	if spec.StartDate != nil {
		in["StartDate"] = float64(spec.StartDate.UnixMilli()) / 1000
	}
	if spec.EndDate != nil {
		in["EndDate"] = float64(spec.EndDate.UnixMilli()) / 1000
	}
	return s.callRESTOut("scheduler", method, "/schedules/"+url.PathEscape(name), in, nil)
}

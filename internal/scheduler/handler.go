package scheduler

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	contentType     = "application/json"
	maxRequestBytes = 1 << 20
)

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	out, err := s.serve(w, r)
	if err != nil {
		var apiErr *awsapi.Error
		if !errors.As(err, &apiErr) {
			apiErr = &awsapi.Error{Status: http.StatusInternalServerError, Code: "InternalServerException", Message: err.Error()}
		}
		w.Header().Set("X-Amzn-ErrorType", apiErr.Code)
		awsapi.WriteJSON(w, contentType, apiErr.Status, map[string]string{"Message": apiErr.Message})
		return
	}
	awsapi.WriteJSON(w, contentType, http.StatusOK, out)
}

// route splits the path into its collection and the escaped name after it.
func route(r *http.Request) (collection, name string, err error) {
	p := strings.TrimPrefix(r.URL.EscapedPath(), "/")
	collection, escaped, _ := strings.Cut(p, "/")
	name, err = url.PathUnescape(escaped)
	return collection, name, err
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request) (any, error) {
	collection, name, err := route(r)
	if err != nil {
		return nil, errValidation("The path is not valid.")
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		return nil, errValidation("The request body could not be read or is too large.")
	}
	q := r.URL.Query()
	switch {
	case collection == "schedules" && name == "" && r.Method == http.MethodGet:
		return s.listSchedulesOp(q)
	case collection == "schedules" && name != "":
		switch r.Method {
		case http.MethodPost:
			return s.putScheduleOp(name, body, true)
		case http.MethodPut:
			return s.putScheduleOp(name, body, false)
		case http.MethodGet:
			return s.getScheduleOp(name, q.Get("groupName"))
		case http.MethodDelete:
			return struct{}{}, s.DeleteSchedule(name, q.Get("groupName"))
		}
	case collection == "schedule-groups" && name == "" && r.Method == http.MethodGet:
		return s.listGroupsOp(q)
	case collection == "schedule-groups" && name != "":
		switch r.Method {
		case http.MethodPost:
			var in struct{ Tags []tag }
			if err := decode(body, &in); err != nil {
				return nil, err
			}
			arn, err := s.CreateScheduleGroup(name, tagMap(in.Tags))
			if err != nil {
				return nil, err
			}
			return map[string]string{"ScheduleGroupArn": arn}, nil
		case http.MethodGet:
			g, err := s.GetScheduleGroup(name)
			if err != nil {
				return nil, err
			}
			return groupWire(g), nil
		case http.MethodDelete:
			return struct{}{}, s.DeleteScheduleGroup(name)
		}
	case collection == "tags" && name != "":
		switch r.Method {
		case http.MethodPost:
			var in struct{ Tags []tag }
			if err := decode(body, &in); err != nil {
				return nil, err
			}
			return struct{}{}, s.TagResource(name, tagMap(in.Tags))
		case http.MethodDelete:
			return struct{}{}, s.UntagResource(name, q["TagKeys"])
		case http.MethodGet:
			tags, err := s.Tags(name)
			if err != nil {
				return nil, err
			}
			out := []tag{}
			for k, v := range tags {
				out = append(out, tag{k, v})
			}
			return map[string][]tag{"Tags": out}, nil
		}
	}
	return nil, &awsapi.Error{Status: http.StatusNotFound, Code: "UnknownOperationException",
		Message: "stratus does not emulate the EventBridge Scheduler operation " + r.Method + " " + r.URL.Path + "."}
}

func decode(body []byte, v any) error {
	if len(body) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, v); err != nil {
		return errValidation("The request body is not valid JSON for this operation: " + err.Error())
	}
	return nil
}

type tag struct {
	Key   string `json:"Key"`
	Value string `json:"Value"`
}

func tagMap(tags []tag) map[string]string {
	out := make(map[string]string, len(tags))
	for _, t := range tags {
		out[t.Key] = t.Value
	}
	return out
}

func epoch(t time.Time) float64 { return float64(t.UnixMilli()) / 1000 }

func fromEpoch(f *float64) *time.Time {
	if f == nil {
		return nil
	}
	t := time.UnixMilli(int64(*f * 1000)).UTC()
	return &t
}

// scheduleWire is a schedule as CreateSchedule, UpdateSchedule and
// GetSchedule carry it.
type scheduleWire struct {
	ActionAfterCompletion      string             `json:"ActionAfterCompletion,omitempty"`
	Arn                        string             `json:"Arn,omitempty"`
	ClientToken                string             `json:"ClientToken,omitempty"`
	CreationDate               *float64           `json:"CreationDate,omitempty"`
	Description                string             `json:"Description,omitempty"`
	EndDate                    *float64           `json:"EndDate,omitempty"`
	FlexibleTimeWindow         FlexibleTimeWindow `json:"FlexibleTimeWindow"`
	GroupName                  string             `json:"GroupName,omitempty"`
	KmsKeyArn                  string             `json:"KmsKeyArn,omitempty"`
	LastModificationDate       *float64           `json:"LastModificationDate,omitempty"`
	Name                       string             `json:"Name,omitempty"`
	ScheduleExpression         string             `json:"ScheduleExpression"`
	ScheduleExpressionTimezone string             `json:"ScheduleExpressionTimezone,omitempty"`
	StartDate                  *float64           `json:"StartDate,omitempty"`
	State                      string             `json:"State,omitempty"`
	Target                     Target             `json:"Target"`
}

func (s *Service) putScheduleOp(name string, body []byte, create bool) (any, error) {
	var in scheduleWire
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	spec := Spec{
		Description: in.Description, ScheduleExpression: in.ScheduleExpression,
		ScheduleExpressionTimezone: in.ScheduleExpressionTimezone, StartDate: fromEpoch(in.StartDate),
		EndDate: fromEpoch(in.EndDate), State: in.State, FlexibleTimeWindow: in.FlexibleTimeWindow,
		Target: in.Target, ActionAfterCompletion: in.ActionAfterCompletion, KmsKeyArn: in.KmsKeyArn,
	}
	var arn string
	var err error
	if create {
		arn, err = s.CreateSchedule(name, in.GroupName, spec)
	} else {
		arn, err = s.UpdateSchedule(name, in.GroupName, spec)
	}
	if err != nil {
		return nil, err
	}
	return map[string]string{"ScheduleArn": arn}, nil
}

func scheduleOut(info ScheduleInfo) scheduleWire {
	created, modified := epoch(info.Created), epoch(info.Modified)
	out := scheduleWire{
		ActionAfterCompletion: info.Spec.ActionAfterCompletion, Arn: info.Arn, CreationDate: &created,
		Description: info.Spec.Description, FlexibleTimeWindow: info.Spec.FlexibleTimeWindow,
		GroupName: info.GroupName, KmsKeyArn: info.Spec.KmsKeyArn, LastModificationDate: &modified,
		Name: info.Name, ScheduleExpression: info.Spec.ScheduleExpression,
		ScheduleExpressionTimezone: info.Spec.ScheduleExpressionTimezone, State: info.Spec.State,
		Target: info.Spec.Target,
	}
	if d := info.Spec.StartDate; d != nil {
		v := epoch(*d)
		out.StartDate = &v
	}
	if d := info.Spec.EndDate; d != nil {
		v := epoch(*d)
		out.EndDate = &v
	}
	return out
}

func (s *Service) getScheduleOp(name, groupName string) (any, error) {
	info, err := s.GetSchedule(name, groupName)
	if err != nil {
		return nil, err
	}
	return scheduleOut(info), nil
}

func (s *Service) listSchedulesOp(q url.Values) (any, error) {
	state := q.Get("State")
	if state != "" && state != stateEnabled && state != stateDisabled {
		return nil, errValidation("State must be ENABLED or DISABLED.")
	}
	all, err := s.ListSchedules(q.Get("ScheduleGroup"), q.Get("NamePrefix"), state)
	if err != nil {
		return nil, err
	}
	items, next, err := page(all, q)
	if err != nil {
		return nil, err
	}
	type summary struct {
		Arn                  string            `json:"Arn"`
		CreationDate         float64           `json:"CreationDate"`
		GroupName            string            `json:"GroupName"`
		LastModificationDate float64           `json:"LastModificationDate"`
		Name                 string            `json:"Name"`
		State                string            `json:"State"`
		Target               map[string]string `json:"Target"`
	}
	out := make([]summary, len(items))
	for i, info := range items {
		out[i] = summary{
			Arn: info.Arn, CreationDate: epoch(info.Created), GroupName: info.GroupName,
			LastModificationDate: epoch(info.Modified), Name: info.Name, State: info.Spec.State,
			Target: map[string]string{"Arn": info.Spec.Target.Arn},
		}
	}
	return struct {
		Schedules []summary `json:"Schedules"`
		NextToken *string   `json:"NextToken,omitempty"`
	}{out, next}, nil
}

type groupOutput struct {
	Arn                  string  `json:"Arn"`
	CreationDate         float64 `json:"CreationDate"`
	LastModificationDate float64 `json:"LastModificationDate"`
	Name                 string  `json:"Name"`
	State                string  `json:"State"`
}

func groupWire(g GroupInfo) groupOutput {
	return groupOutput{Arn: g.Arn, CreationDate: epoch(g.Created), LastModificationDate: epoch(g.Modified), Name: g.Name, State: "ACTIVE"}
}

func (s *Service) listGroupsOp(q url.Values) (any, error) {
	items, next, err := page(s.ListScheduleGroups(q.Get("NamePrefix")), q)
	if err != nil {
		return nil, err
	}
	out := make([]groupOutput, len(items))
	for i, g := range items {
		out[i] = groupWire(g)
	}
	return struct {
		ScheduleGroups []groupOutput `json:"ScheduleGroups"`
		NextToken      *string       `json:"NextToken,omitempty"`
	}{out, next}, nil
}

// page returns the items from the NextToken's position, at most MaxResults
// (1 to 100) of them.
func page[T any](items []T, q url.Values) ([]T, *string, error) {
	n := 100
	if v := q.Get("MaxResults"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 1 || parsed > 100 {
			return nil, nil, errValidation("MaxResults must be between 1 and 100.")
		}
		n = parsed
	}
	start := 0
	if token := q.Get("NextToken"); token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err == nil {
			start, err = strconv.Atoi(string(raw))
		}
		if err != nil || start < 0 || start > len(items) {
			return nil, nil, errValidation("The NextToken is not valid.")
		}
	}
	end := min(start+n, len(items))
	var next *string
	if end < len(items) {
		t := base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(end)))
		next = &t
	}
	return items[start:end], next, nil
}

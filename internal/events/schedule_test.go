package events

import (
	"testing"
	"time"
)

func TestScheduleValidation(t *testing.T) {
	valid := []string{
		"rate(1 minute)", "rate(5 minutes)", "rate(1 hour)", "rate(12 hours)", "rate(1 day)", "rate(7 days)",
		"cron(0 10 * * ? *)", "cron(15 12 * * ? *)", "cron(0 18 ? * MON-FRI *)", "cron(0 8 1 * ? *)",
		"cron(0/15 * * * ? *)", "cron(0/10 * ? * MON-FRI *)", "cron(0/5 8-17 ? * MON-FRI *)",
		"cron(0 9 ? * 2#1 *)", "cron(0 0 L * ? *)", "cron(0 0 ? * 6L *)", "cron(0 0 15W * ? *)",
		"cron(0 0 LW * ? *)", "cron(30 2 1 JAN,JUL ? 2027-2030)", "cron(0 0 ? * FRI-MON *)",
	}
	for _, expr := range valid {
		if err := ValidateSchedule(expr); err != nil {
			t.Errorf("ValidateSchedule(%q) = %v, want valid", expr, err)
		}
	}
	invalid := []string{
		"", "rate(0 minutes)", "rate(1 minutes)", "rate(5 minute)", "rate(5 seconds)", "rate(-1 days)",
		"rate(5minutes)", "cron(0 10 * * * *)", "cron(0 10 ? * ? *)", "cron(0 10 * *)", "cron(60 10 * * ? *)",
		"cron(0 24 * * ? *)", "cron(0 0 32 * ? *)", "cron(0 0 ? * 8 *)", "cron(0 0 * 13 ? *)",
		"cron(0 0 * * ? 1969)", "cron(0 0 ? * 2#6 *)", "at(2027-01-01T00:00:00)", "cron(0 0 * * ? *",
	}
	for _, expr := range invalid {
		if err := ValidateSchedule(expr); err == nil {
			t.Errorf("ValidateSchedule(%q) = nil, want an error", expr)
		}
	}
}

func TestScheduleNext(t *testing.T) {
	// Friday 18 December 2026, 10:07:30 UTC.
	from := time.Date(2026, 12, 18, 10, 7, 30, 0, time.UTC)
	cases := []struct {
		expr string
		want time.Time
	}{
		{"rate(5 minutes)", from.Add(5 * time.Minute)},
		{"rate(1 day)", from.Add(24 * time.Hour)},
		{"cron(0 10 * * ? *)", time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)},
		{"cron(0/15 * * * ? *)", time.Date(2026, 12, 18, 10, 15, 0, 0, time.UTC)},
		{"cron(0 18 ? * MON-FRI *)", time.Date(2026, 12, 18, 18, 0, 0, 0, time.UTC)},
		{"cron(0 9 ? * MON-FRI *)", time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)},
		{"cron(0 8 1 * ? *)", time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)},
		{"cron(0 0 L * ? *)", time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)},
		{"cron(0 0 ? * 6L *)", time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)},
		{"cron(0 9 ? * 2#1 *)", time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)},
		{"cron(0 0 1W * ? *)", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"cron(0 0 ? * SAT-SUN *)", time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)},
		{"cron(0 0 ? * FRI-MON *)", time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)},
		{"cron(30 2 1 JAN,JUL ? 2028)", time.Date(2028, 1, 1, 2, 30, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		s, err := parseRuleSchedule(tc.expr)
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		if got := s.next(from); !got.Equal(tc.want) {
			t.Errorf("%s: next(%v) = %v, want %v", tc.expr, from, got, tc.want)
		}
	}
	// 1W of a month whose first is a Saturday is Monday the 3rd.
	s, _ := parseRuleSchedule("cron(0 0 1W * ? *)")
	if got, want := s.next(time.Date(2027, 4, 25, 0, 0, 0, 0, time.UTC)), time.Date(2027, 5, 3, 0, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("1W in May 2027 = %v, want %v", got, want)
	}
}

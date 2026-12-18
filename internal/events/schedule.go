package events

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

// A schedule tells when a scheduled rule fires: rate(...) every period, or
// cron(...) with the six fields of EventBridge's cron syntax, in UTC.
type schedule interface {
	// next is the first time the schedule fires strictly after t.
	next(t time.Time) time.Time
}

var rateExpr = regexp.MustCompile(`^rate\((\d+) (minutes?|hours?|days?)\)$`)

type rateSchedule struct{ period time.Duration }

func (r rateSchedule) next(t time.Time) time.Time { return t.Add(r.period) }

func errSchedule() error { return errValidation("Parameter ScheduleExpression is not valid.") }

// ValidateSchedule checks a rule's schedule expression as PutRule does.
func ValidateSchedule(expr string) error {
	_, err := parseRuleSchedule(expr)
	return err
}

func parseRuleSchedule(expr string) (schedule, error) {
	switch {
	case strings.HasPrefix(expr, "rate("):
		r, ok := parseRate(expr)
		if !ok {
			return nil, errSchedule()
		}
		return r, nil
	case strings.HasPrefix(expr, "cron(") && strings.HasSuffix(expr, ")"):
		c, ok := parseCron(expr[len("cron(") : len(expr)-1])
		if !ok {
			return nil, errSchedule()
		}
		return c, nil
	}
	return nil, errSchedule()
}

// parseRate reads rate(value unit): the unit is singular for 1 and plural
// otherwise, as EventBridge requires.
func parseRate(expr string) (rateSchedule, bool) {
	m := rateExpr.FindStringSubmatch(expr)
	if m == nil {
		return rateSchedule{}, false
	}
	n, err := strconv.Atoi(m[1])
	if err != nil || n < 1 || n > 1_000_000 {
		return rateSchedule{}, false
	}
	unit := m[2]
	if (n == 1) == strings.HasSuffix(unit, "s") {
		return rateSchedule{}, false
	}
	per := map[string]time.Duration{"minute": time.Minute, "hour": time.Hour, "day": 24 * time.Hour}[strings.TrimSuffix(unit, "s")]
	return rateSchedule{period: time.Duration(n) * per}, true
}

// cronSchedule is a parsed cron expression: minutes hours day-of-month
// month day-of-week year.
type cronSchedule struct {
	minutes, hours, months [64]bool
	years                  map[int]bool // nil: every year
	dom                    *domSpec     // nil: "?"
	dow                    *dowSpec     // nil: "?"
	loc                    *time.Location
}

type domSpec struct {
	days        [32]bool
	last        bool // L
	lastWeekday bool // LW
	weekday     []int
}

type dowSpec struct {
	days [8]bool // 1 = Sunday ... 7 = Saturday
	last []int   // dL: the last such day of the month
	nth  [][2]int
}

var (
	monthNames = map[string]int{"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6, "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}
	dayNames   = map[string]int{"SUN": 1, "MON": 2, "TUE": 3, "WED": 4, "THU": 5, "FRI": 6, "SAT": 7}
)

func parseCron(body string) (*cronSchedule, bool) {
	fields := strings.Fields(body)
	if len(fields) != 6 {
		return nil, false
	}
	c := &cronSchedule{loc: time.UTC}
	if !parseSet(fields[0], 0, 59, nil, c.minutes[:]) ||
		!parseSet(fields[1], 0, 23, nil, c.hours[:]) ||
		!parseSet(fields[3], 1, 12, monthNames, c.months[:]) {
		return nil, false
	}
	if (fields[2] == "?") == (fields[4] == "?") {
		return nil, false // exactly one of day-of-month and day-of-week is "?"
	}
	if fields[2] != "?" {
		d, ok := parseDom(fields[2])
		if !ok {
			return nil, false
		}
		c.dom = d
	}
	if fields[4] != "?" {
		d, ok := parseDow(fields[4])
		if !ok {
			return nil, false
		}
		c.dow = d
	}
	if fields[5] != "*" {
		years := make([]bool, 2200)
		if !parseSet(fields[5], 1970, 2199, nil, years) {
			return nil, false
		}
		c.years = map[int]bool{}
		for y, ok := range years {
			if ok {
				c.years[y] = true
			}
		}
	}
	return c, true
}

// parseSet reads a list of values, ranges and increments into set.
func parseSet(field string, lo, hi int, names map[string]int, set []bool) bool {
	for _, item := range strings.Split(field, ",") {
		step := 1
		if base, inc, ok := strings.Cut(item, "/"); ok {
			n, err := strconv.Atoi(inc)
			if err != nil || n < 1 {
				return false
			}
			item, step = base, n
		}
		from, to := lo, hi
		switch {
		case item == "*":
		case strings.Contains(item, "-"):
			a, b, _ := strings.Cut(item, "-")
			var ok1, ok2 bool
			from, ok1 = value(a, lo, hi, names)
			to, ok2 = value(b, lo, hi, names)
			if !ok1 || !ok2 {
				return false
			}
		default:
			v, ok := value(item, lo, hi, names)
			if !ok {
				return false
			}
			from = v
			if step == 1 {
				to = v
			}
		}
		if from <= to {
			for v := from; v <= to; v += step {
				set[v] = true
			}
		} else { // a range that wraps, such as FRI-MON
			n := (hi - from) + (to - lo) + 1
			for k := 0; k <= n-1; k += step {
				v := from + k
				if v > hi {
					v -= hi - lo + 1
				}
				set[v] = true
			}
		}
	}
	return true
}

func value(s string, lo, hi int, names map[string]int) (int, bool) {
	if v, ok := names[strings.ToUpper(s)]; ok {
		return v, true
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < lo || v > hi {
		return 0, false
	}
	return v, true
}

func parseDom(field string) (*domSpec, bool) {
	d := &domSpec{}
	for _, item := range strings.Split(field, ",") {
		switch {
		case item == "L":
			d.last = true
		case item == "LW":
			d.lastWeekday = true
		case strings.HasSuffix(item, "W"):
			n, err := strconv.Atoi(strings.TrimSuffix(item, "W"))
			if err != nil || n < 1 || n > 31 {
				return nil, false
			}
			d.weekday = append(d.weekday, n)
		default:
			if !parseSet(item, 1, 31, nil, d.days[:]) {
				return nil, false
			}
		}
	}
	return d, true
}

func parseDow(field string) (*dowSpec, bool) {
	d := &dowSpec{}
	for _, item := range strings.Split(field, ",") {
		switch {
		case item == "L":
			d.days[7] = true
		case strings.HasSuffix(item, "L"):
			v, ok := value(strings.TrimSuffix(item, "L"), 1, 7, dayNames)
			if !ok {
				return nil, false
			}
			d.last = append(d.last, v)
		case strings.Contains(item, "#"):
			a, b, _ := strings.Cut(item, "#")
			v, ok := value(a, 1, 7, dayNames)
			n, err := strconv.Atoi(b)
			if !ok || err != nil || n < 1 || n > 5 {
				return nil, false
			}
			d.nth = append(d.nth, [2]int{v, n})
		default:
			if !parseSet(item, 1, 7, dayNames, d.days[:]) {
				return nil, false
			}
		}
	}
	return d, true
}

func daysIn(year int, month time.Month) int {
	return time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func (d *domSpec) matches(t time.Time) bool {
	day, last := t.Day(), daysIn(t.Year(), t.Month())
	if d.days[day] || (d.last && day == last) {
		return true
	}
	if d.lastWeekday && day == nearestWeekday(t.Year(), t.Month(), last) {
		return true
	}
	for _, n := range d.weekday {
		if n <= last && day == nearestWeekday(t.Year(), t.Month(), n) {
			return true
		}
	}
	return false
}

// nearestWeekday is the weekday nearest to the day, in the same month.
func nearestWeekday(year int, month time.Month, day int) int {
	switch time.Date(year, month, day, 0, 0, 0, 0, time.UTC).Weekday() {
	case time.Saturday:
		if day == 1 {
			return 3
		}
		return day - 1
	case time.Sunday:
		if day == daysIn(year, month) {
			return day - 2
		}
		return day + 1
	}
	return day
}

func (d *dowSpec) matches(t time.Time) bool {
	wd := int(t.Weekday()) + 1
	if d.days[wd] {
		return true
	}
	for _, v := range d.last {
		if v == wd && t.Day()+7 > daysIn(t.Year(), t.Month()) {
			return true
		}
	}
	for _, nth := range d.nth {
		if nth[0] == wd && (t.Day()-1)/7+1 == nth[1] {
			return true
		}
	}
	return false
}

func (c *cronSchedule) dayMatches(t time.Time) bool {
	if c.dom != nil {
		return c.dom.matches(t)
	}
	return c.dow.matches(t)
}

// next finds the first minute after t that the expression names, searching
// up to the last year cron accepts.
func (c *cronSchedule) next(after time.Time) time.Time {
	t := after.In(c.loc).Truncate(time.Minute).Add(time.Minute)
	for t.Year() <= 2199 {
		if c.years != nil && !c.years[t.Year()] {
			t = time.Date(t.Year()+1, 1, 1, 0, 0, 0, 0, c.loc)
			continue
		}
		if !c.months[int(t.Month())] {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, c.loc)
			continue
		}
		if !c.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, c.loc)
			continue
		}
		if !c.hours[t.Hour()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, c.loc)
			continue
		}
		if !c.minutes[t.Minute()] {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

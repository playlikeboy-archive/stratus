package dynamodb

import (
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
)

// burstSeconds is how many seconds of unused provisioned throughput DynamoDB
// keeps for later bursts.
const burstSeconds = 300

// EnforceCapacity makes the service refuse the reads and writes that exceed
// the provisioned throughput of a table or a global secondary index, as
// DynamoDB does. Tables in the PAY_PER_REQUEST mode are never throttled. It
// must be called before the service serves requests.
//
// Each provisioned table, and each of its global secondary indexes, has a
// budget of read and of write capacity units that fills at its
// ReadCapacityUnits and WriteCapacityUnits a second, by the service's
// clock, up to burstSeconds seconds' worth. A request is refused when a
// budget it draws on is used up; one that is let in takes what it consumes,
// even when that is more than the budget holds, and later requests wait
// until the budget is back in credit.
func (s *Service) EnforceCapacity() { s.capacity = true }

// budget is the capacity units left of one kind, read or write, of a table
// or a global secondary index.
type budget struct {
	rate  float64 // units a second
	units float64 // what is left; below zero after a request that took more
	at    time.Time
}

// refill brings b up to now, at rate units a second.
func (b *budget) refill(rate float64, now time.Time) {
	if elapsed := now.Sub(b.at).Seconds(); elapsed > 0 {
		b.units += elapsed * b.rate
	}
	b.at, b.rate = now, rate
	b.units = min(b.units, burstSeconds*rate)
}

// rateOf is the capacity units a second of reads, or of writes, of the
// table or, when index names one, of that global secondary index; 0 for a
// table in the PAY_PER_REQUEST mode, which is not limited, and for an index
// the table does not have.
func (t *table) rateOf(index string, write bool) float64 {
	if t.spec.BillingMode != Provisioned {
		return 0
	}
	read, wr := t.spec.ReadCapacity, t.spec.WriteCapacity
	if index != "" {
		i := slices.IndexFunc(t.spec.GlobalIndexes, func(g IndexSpec) bool { return g.Name == index })
		if i < 0 {
			return 0
		}
		// An index without throughput of its own has its table's.
		if g := t.spec.GlobalIndexes[i]; g.ReadCapacity != 0 {
			read, wr = g.ReadCapacity, g.WriteCapacity
		}
	}
	if write {
		return float64(wr)
	}
	return float64(read)
}

func budgetKey(index string, write bool) string {
	if write {
		return "write/" + index
	}
	return "read/" + index
}

// budgetOf is the budget of reads, or of writes, of the table or, when
// index names one, of that global secondary index: nil for a table in the
// PAY_PER_REQUEST mode, which has none. A budget starts with one second's
// worth, at since. The caller holds the lock.
func (t *table) budgetOf(index string, write bool, since, now time.Time) *budget {
	rate := t.rateOf(index, write)
	if rate == 0 {
		return nil
	}
	key := budgetKey(index, write)
	b, ok := t.budgets[key]
	if !ok {
		if t.budgets == nil {
			t.budgets = map[string]*budget{}
		}
		b = &budget{rate: rate, units: rate, at: since}
		t.budgets[key] = b
	}
	b.refill(rate, now)
	return b
}

// rebudget brings the budgets of t in line with its throughput after an
// UpdateTable: what was unused until now stays, a budget fills at its new
// rate from now on, and those of a table or an index that is provisioned
// only now start now. The caller holds the lock.
func (s *Service) rebudget(t *table, now time.Time) {
	if !s.capacity {
		return
	}
	for key, b := range t.budgets {
		index := key[strings.Index(key, "/")+1:]
		rate := t.rateOf(index, strings.HasPrefix(key, "write/"))
		if rate == 0 {
			delete(t.budgets, key)
			continue
		}
		b.refill(b.rate, now)
		b.refill(rate, now)
	}
	for _, index := range append([]string{""}, globalIndexNames(t.spec)...) {
		t.budgetOf(index, false, now, now)
		t.budgetOf(index, true, now, now)
	}
}

func globalIndexNames(spec TableSpec) []string {
	names := make([]string, len(spec.GlobalIndexes))
	for i, g := range spec.GlobalIndexes {
		names[i] = g.Name
	}
	return names
}

// throttlingReason says which table or index throttled a request, and why:
// DynamoDB's ThrottlingReason.
type throttlingReason struct {
	Reason   string `json:"reason"`
	Resource string `json:"resource"`

	table string // the table's name
	index bool   // the resource is a global secondary index
}

// draw is what a request takes from one budget.
type draw struct {
	budget *budget
	units  float64
	reason throttlingReason
}

// draws lists what the capacity ct counted takes from the budgets of the
// provisioned tables and indexes. The caller holds the lock.
func (s *Service) draws(ct *capacityTracker) []draw {
	now := s.clock.Now()
	var out []draw
	add := func(t *table, index string, write bool, units float64) {
		if units <= 0 {
			return
		}
		b := t.budgetOf(index, write, t.createdAt, now)
		if b == nil {
			return
		}
		reason := throttlingReason{Reason: "Table", Resource: t.arn, table: t.spec.Name}
		if index != "" {
			reason.Reason, reason.Resource, reason.index = "Index", t.arn+"/index/"+index, true
		}
		if write {
			reason.Reason += "Write"
		} else {
			reason.Reason += "Read"
		}
		reason.Reason += "ProvisionedThroughputExceeded"
		out = append(out, draw{budget: b, units: units, reason: reason})
	}
	for _, name := range ct.order {
		tc := ct.tables[name]
		t, ok := s.tables[name]
		if !ok {
			continue
		}
		// A local secondary index draws on its table's throughput.
		add(t, "", false, tc.baseRead+sumValues(tc.lsiRead))
		add(t, "", true, tc.baseWrite+sumValues(tc.lsiWrite))
		for _, index := range slices.Sorted(maps.Keys(tc.gsiRead)) {
			add(t, index, false, tc.gsiRead[index])
		}
		for _, index := range slices.Sorted(maps.Keys(tc.gsiWrite)) {
			add(t, index, true, tc.gsiWrite[index])
		}
	}
	return out
}

// consume takes the capacity ct counted from the budgets it draws on, or,
// when one of them is used up, takes nothing and returns why. It returns
// nil, and takes nothing, when capacity is not enforced. The caller holds
// the lock.
func (s *Service) consume(ct *capacityTracker) []throttlingReason {
	if !s.capacity {
		return nil
	}
	draws := s.draws(ct)
	var reasons []throttlingReason
	for _, d := range draws {
		if d.budget.units <= 0 {
			reasons = append(reasons, d.reason)
		}
	}
	if reasons != nil {
		return reasons
	}
	for _, d := range draws {
		d.budget.units -= d.units
	}
	return nil
}

// consumeOrFail is consume for an operation that fails as a whole when it
// is throttled.
func (s *Service) consumeOrFail(ct *capacityTracker) error {
	if reasons := s.consume(ct); reasons != nil {
		return errThroughputExceeded(reasons)
	}
	return nil
}

// consumeWrite takes what the write w to t costs.
func (s *Service) consumeWrite(t *table, w write) error {
	if !s.capacity {
		return nil
	}
	ct := newCapacityTracker()
	ct.addWrite(t, w, 1.0)
	return s.consumeOrFail(ct)
}

// consumeRead takes what a read of sizeBytes from t, through ix, costs.
func (s *Service) consumeRead(t *table, ix *index, sizeBytes int, consistent bool) error {
	if !s.capacity {
		return nil
	}
	ct := newCapacityTracker()
	ct.addRead(t, ix, sizeBytes, consistent, 1.0)
	return s.consumeOrFail(ct)
}

// errThroughputExceeded is DynamoDB's answer to a request that a table or
// an index has no capacity left for.
func errThroughputExceeded(reasons []throttlingReason) *apiError {
	reasons = slices.CompactFunc(slices.Clone(reasons), func(a, b throttlingReason) bool {
		return a.Reason == b.Reason && a.Resource == b.Resource
	})
	return &apiError{
		status:     http.StatusBadRequest,
		namespace:  namespace,
		code:       "ProvisionedThroughputExceededException",
		message:    provisionedThroughputExceeded,
		throttling: reasons,
	}
}

// The messages of a transaction's cancellation reason
// ProvisionedThroughputExceeded.
const (
	tableThroughputExceeded = "The level of configured provisioned throughput for the table was exceeded. " +
		"Consider increasing your provisioning level with the UpdateTable API."
	indexThroughputExceeded = "The level of configured provisioned throughput for one or more global secondary " +
		"indexes of the table was exceeded. Consider increasing your provisioning level for the under-provisioned " +
		"global secondary indexes with the UpdateTable API."
)

// transactionThrottled is the TransactionCanceledException of a transaction
// that reasons throttled: each action on a throttled table carries the
// reason ProvisionedThroughputExceeded, the others None. tables names the
// table of each action, in order.
func transactionThrottled(tables []string, reasons []throttlingReason) *apiError {
	messages := map[string]string{}
	for _, r := range reasons {
		if _, ok := messages[r.table]; !ok || !r.index {
			messages[r.table] = tableThroughputExceeded
			if r.index {
				messages[r.table] = indexThroughputExceeded
			}
		}
	}
	out := make([]cancellationReason, len(tables))
	for i, name := range tables {
		out[i] = cancellationReason{Code: "None"}
		if message, ok := messages[name]; ok {
			out[i] = cancellationReason{Code: "ProvisionedThroughputExceeded", Message: message}
		}
	}
	return errTransactionCanceled(out)
}

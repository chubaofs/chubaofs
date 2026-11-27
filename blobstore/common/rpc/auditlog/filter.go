// Copyright 2022 The CubeFS Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package auditlog

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// LogFilter filter log with queries.
type LogFilter interface {
	Filter(*AuditLog) bool
}

// FilterConfig config of log filter.
// Returns Must && MustNot && Should.
type FilterConfig struct {
	Must    Conditions `json:"must"`     // all conditions must be true.
	MustNot Conditions `json:"must_not"` // all conditions must be false.
	Should  Conditions `json:"should"`   // true only if any of condition is true.
}

// Conditions compare condition.
// term   // equal
// match  // contains
// regexp // regexp
// range  // int range, multi-ranges like "200-203,410-420,500-"
// map[field]string or map[field][]string
type Conditions map[string]map[string]any

type condFunc func(*AuditLog) bool

// condWithCost pairs a compiled condition with its estimated evaluation
// cost, used to order conditions once at construction time.
type condWithCost struct {
	fn   condFunc
	cost int
}

type filters struct {
	filters []*filter
}

func newLogFilter(cfgs []FilterConfig) (LogFilter, error) {
	fs := &filters{}
	for _, cfg := range cfgs {
		f, err := newFilter(cfg)
		if err != nil {
			return nil, err
		}
		fs.filters = append(fs.filters, f)
	}
	return fs, nil
}

func (fs *filters) Filter(log *AuditLog) bool {
	for idx := range fs.filters {
		if fs.filters[idx].Filter(log) {
			return true
		}
	}
	return false
}

// filter is immutable after construction: and/or are plain condition slices
// ordered by estimated cost, so Filter takes no locks and touches no shared
// writable state on the hot path.
type filter struct {
	and []condFunc
	or  []condFunc
}

func getConditions(operation, field string, value any) ([]condFunc, error) {
	var values []string
	switch val := value.(type) {
	case string:
		values = []string{val}
	case []string:
		values = val[:]
	case []any:
		for idx := range val {
			if x, ok := val[idx].(string); ok {
				values = append(values, x)
			}
		}
	default:
		return nil, fmt.Errorf("invalid value:%v", value)
	}
	funcs := make([]condFunc, 0, len(values))
	for _, val := range values {
		cond, err := parse(operation, field, val)
		if err != nil {
			return nil, err
		}
		funcs = append(funcs, cond)
	}
	return funcs, nil
}

func newFilter(cfg FilterConfig) (*filter, error) {
	f := new(filter)
	var and, or []condWithCost
	for operation, fields := range cfg.Must {
		for field, value := range fields {
			conds, err := getConditions(operation, field, value)
			if err != nil {
				return nil, err
			}
			for idx := range conds {
				and = append(and, condWithCost{fn: conds[idx], cost: condCost(operation, field)})
			}
		}
	}
	for operation, fields := range cfg.MustNot {
		for field, value := range fields {
			conds, err := getConditions(operation, field, value)
			if err != nil {
				return nil, err
			}
			for idx := range conds {
				cond := conds[idx]
				notCond := func(log *AuditLog) bool { return !cond(log) }
				and = append(and, condWithCost{fn: notCond, cost: condCost(operation, field)})
			}
		}
	}
	for operation, fields := range cfg.Should {
		for field, value := range fields {
			conds, err := getConditions(operation, field, value)
			if err != nil {
				return nil, err
			}
			for idx := range conds {
				or = append(or, condWithCost{fn: conds[idx], cost: condCost(operation, field)})
			}
		}
	}

	// order cheap conditions first so they short-circuit expensive ones,
	// replacing the runtime priority heap that cost a lock and atomics per log
	sortCondsByCost(and)
	sortCondsByCost(or)
	f.and = condsOf(and)
	f.or = condsOf(or)
	return f, nil
}

// condCost estimates the evaluation cost of a condition on a single log.
func condCost(operation, field string) int {
	cost := 0
	switch field {
	case "req_header", "ReqHeader", "resp_header", "RespHeader":
		// header fields re-encode the whole map on every evaluation,
		// a distinct class costlier than any single-field condition (max 10)
		cost += 20
	case "resp_body", "RespBody":
		cost += 5
	}
	switch operation {
	case "term", "range":
		cost += 1
	case "match":
		cost += 3
	case "regexp":
		cost += 5
	}
	return cost
}

func sortCondsByCost(conds []condWithCost) {
	sort.SliceStable(conds, func(i, j int) bool { return conds[i].cost < conds[j].cost })
}

func condsOf(conds []condWithCost) []condFunc {
	if len(conds) == 0 {
		return nil
	}
	fns := make([]condFunc, len(conds))
	for idx := range conds {
		fns[idx] = conds[idx].fn
	}
	return fns
}

// Filter reports whether the log matches this filter. It is safe for
// concurrent use without locking.
func (f *filter) Filter(log *AuditLog) bool {
	for idx := range f.and {
		if !f.and[idx](log) {
			return false
		}
	}

	for idx := range f.or {
		if f.or[idx](log) {
			return true
		}
	}
	return len(f.or) == 0
}

func parse(operation, field, value string) (condFunc, error) {
	var getStrField func(log *AuditLog) string
	var getIntField func(log *AuditLog) int64

	switch field {
	case "req_type", "ReqType":
		getStrField = func(log *AuditLog) string { return log.ReqType }
	case "module", "Module":
		getStrField = func(log *AuditLog) string { return log.Module }
	case "method", "Method":
		getStrField = func(log *AuditLog) string { return log.Method }
	case "path", "Path":
		getStrField = func(log *AuditLog) string { return log.Path }
	case "req_header", "ReqHeader":
		getStrField = func(log *AuditLog) string { return string(log.ReqHeader.Encode()) }
	case "req_params", "ReqParams":
		getStrField = func(log *AuditLog) string { return log.ReqParams }
	case "resp_header", "RespHeader":
		getStrField = func(log *AuditLog) string { return string(log.RespHeader.Encode()) }
	case "resp_body", "RespBody":
		getStrField = func(log *AuditLog) string { return log.RespBody }

	case "start_time", "StartTime":
		getIntField = func(log *AuditLog) int64 { return log.StartTime }
	case "status_code", "StatusCode":
		getIntField = func(log *AuditLog) int64 { return int64(log.StatusCode) }
	case "resp_length", "RespLength":
		getIntField = func(log *AuditLog) int64 { return log.RespLength }
	case "duration", "Duration":
		getIntField = func(log *AuditLog) int64 { return log.Duration }
	default:
		// do nothing
	}

	if getStrField != nil {
		switch operation {
		case "term":
			return func(log *AuditLog) bool { return getStrField(log) == value }, nil
		case "match":
			return func(log *AuditLog) bool { return strings.Contains(getStrField(log), value) }, nil
		case "regexp":
			reg, err := regexp.Compile(value)
			if err != nil {
				return nil, err
			}
			return func(log *AuditLog) bool { return reg.MatchString(getStrField(log)) }, nil
		default:
			return nil, fmt.Errorf("unsupported operation:%s", operation)
		}
	}
	if getIntField != nil {
		switch operation {
		case "term":
			val, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid value:%s", value)
			}
			return func(log *AuditLog) bool { return getIntField(log) == val }, nil
		case "range":
			strs := strings.Split(value, ",")
			ranges := make([][2]int64, 0, len(strs))
			for _, str := range strs {
				se := strings.Split(str, "-")
				if len(se) != 2 {
					return nil, fmt.Errorf("invalid range:%s", value)
				}

				start := int64(math.MinInt64)
				if se[0] != "" {
					i, err := strconv.ParseInt(se[0], 10, 64)
					if err != nil {
						return nil, fmt.Errorf("invalid range:%s", str)
					}
					start = i
				}
				end := int64(math.MaxInt64)
				if se[1] != "" {
					i, err := strconv.ParseInt(se[1], 10, 64)
					if err != nil {
						return nil, fmt.Errorf("invalid range:%s", str)
					}
					end = i
				}
				ranges = append(ranges, [2]int64{start, end})
			}

			return func(log *AuditLog) bool {
				val := getIntField(log)
				for idx := range ranges {
					if val >= ranges[idx][0] && val <= ranges[idx][1] {
						return true
					}
				}
				return false
			}, nil
		default:
			return nil, fmt.Errorf("unsupported operation:%s", operation)
		}
	}

	return nil, fmt.Errorf("unsupported field:%s operation:%s", field, operation)
}

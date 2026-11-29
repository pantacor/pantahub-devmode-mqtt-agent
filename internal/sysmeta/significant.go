// Copyright (c) 2026 Pantacor Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
//   Unless required by applicable law or agreed to in writing, software
//   distributed under the License is distributed on an "AS IS" BASIS,
//   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//   See the License for the specific language governing permissions and
//   limitations under the License.
//

package sysmeta

import (
	"encoding/json"
	"reflect"
)

type kind int

const (
	exact kind = iota // any change counts
	never             // a change is no reason to send
	rel               // a change counts from a percentage of the old value
)

type rule struct {
	kind kind
	pct  int
}

// defaultPct is Pantavisor's metadata.devmeta.threshold.
const defaultPct = 1

// Rules are the ones of pv_devmeta_sig_sysinfo and pv_devmeta_sig_storage;
// fields not listed are compared exactly.
var sysinfoRules = map[string]rule{
	"uptime": {kind: never}, "idle": {kind: never},
	"loads.0": {kind: never}, "loads.1": {kind: never}, "loads.2": {kind: never}, "sharedram": {kind: never},
	"procs": {kind: rel, pct: 10}, "freeram": {kind: rel, pct: 25}, "bufferram": {kind: rel, pct: 25},
	"freeswap": {kind: rel, pct: 25}, "freehigh": {kind: rel, pct: 25},
}

var storageRules = map[string]rule{"free": {kind: rel}, "real_free": {kind: rel}}

// Significant says whether next differs from prev enough to send key.
func Significant(key string, prev, next any) bool {
	switch key {
	case KeyTime:
		return false
	case KeySysinfo:
		return objSignificant(prev, next, sysinfoRules)
	case KeyStorage:
		return objSignificant(prev, next, storageRules)
	}
	return !reflect.DeepEqual(prev, next)
}

// objSignificant compares two flat objects field by field. Anything it cannot
// read counts as a change.
func objSignificant(prev, next any, rules map[string]rule) bool {
	p, ok1 := prev.(map[string]any)
	n, ok2 := next.(map[string]any)
	if !ok1 || !ok2 {
		return true
	}
	for k, nv := range n {
		r := rules[k]
		if r.kind == never {
			continue
		}
		pv, ok := p[k]
		if !ok {
			return true
		}
		if reflect.DeepEqual(pv, nv) {
			continue
		}
		if r.kind == exact || numSignificant(pv, nv, r.pct) {
			return true
		}
	}
	for k := range p {
		if _, ok := n[k]; !ok && rules[k].kind != never {
			return true
		}
	}
	return false
}

// numSignificant is pv_devmeta_sig_num.
func numSignificant(prev, next any, pct int) bool {
	a, ok1 := toFloat(prev)
	b, ok2 := toFloat(next)
	if !ok1 || !ok2 {
		return true
	}
	if pct <= 0 {
		pct = defaultPct
	}
	delta := b - a
	if delta < 0 {
		delta = -delta
	}
	base := a
	if base < 0 {
		base = -base
	}
	// a percentage of nearly nothing is noise: take any whole-unit move
	if base < 1 {
		return delta >= 1
	}
	return delta*100 >= base*float64(pct)
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case uint64:
		return float64(x), true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	}
	return 0, false
}

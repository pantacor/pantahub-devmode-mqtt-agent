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

import "testing"

func TestNumSignificant(t *testing.T) {
	for _, c := range []struct {
		prev, next uint64
		pct        int
		want       bool
	}{
		{0, 0, 10, false}, {0, 1, 10, true}, // nothing to take a percentage of: a whole unit counts
		{100, 109, 10, false}, {100, 110, 10, true}, {100, 91, 10, false}, {100, 90, 10, true},
		{1000, 1009, 0, false}, {1000, 1010, 0, true}, // the default is 1 percent
		{1, 1, 25, false},
	} {
		if got := numSignificant(c.prev, c.next, c.pct); got != c.want {
			t.Errorf("%d -> %d at %d%%: %v", c.prev, c.next, c.pct, got)
		}
	}
}

func TestSignificant(t *testing.T) {
	sys := func(mod func(m map[string]any)) map[string]any {
		m := map[string]any{
			"uptime": fixed(100), "idle": fixed(900), "loads.0": uint64(1), "sharedram": uint64(10),
			"procs": uint64(100), "freeram": uint64(1000), "bufferram": uint64(1000), "freeswap": uint64(0), "freehigh": uint64(0),
			"totalram": uint64(5000), "totalswap": uint64(0), "totalhigh": uint64(0), "mem_unit": uint64(1),
		}
		if mod != nil {
			mod(m)
		}
		return m
	}
	store := func(free, real, total, reserved uint64) map[string]any {
		return map[string]any{"free": free, "real_free": real, "total": total, "reserved": reserved}
	}
	for _, c := range []struct {
		name       string
		key        string
		prev, next any
		want       bool
	}{
		{"time never", KeyTime, "a", "b", false},
		{"uptime, idle, loads, sharedram never", KeySysinfo, sys(nil), sys(func(m map[string]any) {
			m["uptime"], m["idle"], m["loads.0"], m["sharedram"] = fixed(500), fixed(2000), uint64(99), uint64(9999)
		}), false},
		{"procs under 10%", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["procs"] = uint64(109) }), false},
		{"procs at 10%", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["procs"] = uint64(110) }), true},
		{"freeram under 25%", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["freeram"] = uint64(1249) }), false},
		{"freeram at 25%", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["freeram"] = uint64(750) }), true},
		{"bufferram at 25%", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["bufferram"] = uint64(1250) }), true},
		{"freeswap from zero", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["freeswap"] = uint64(1) }), true},
		{"totalram is exact", KeySysinfo, sys(nil), sys(func(m map[string]any) { m["totalram"] = uint64(5001) }), true},
		{"a field appears", KeySysinfo, sys(func(m map[string]any) { delete(m, "idle") }), sys(nil), false},
		{"a field goes", KeySysinfo, sys(nil), sys(func(m map[string]any) { delete(m, "procs") }), true},
		{"not an object", KeySysinfo, "x", sys(nil), true},
		{"storage free under 1%", KeyStorage, store(1000, 1000, 9, 0), store(1009, 1009, 9, 0), false},
		{"storage free at 1%", KeyStorage, store(1000, 1000, 9, 0), store(990, 1000, 9, 0), true},
		{"storage real_free at 1%", KeyStorage, store(1000, 1000, 9, 0), store(1000, 1010, 9, 0), true},
		{"storage total exact", KeyStorage, store(1000, 1000, 9, 0), store(1000, 1000, 10, 0), true},
		{"storage reserved exact", KeyStorage, store(1000, 1000, 9, 0), store(1000, 1000, 9, 1), true},
		{"interfaces exact", KeyIfaces, map[string]any{"a": []string{"1"}}, map[string]any{"a": []string{"2"}}, true},
		{"interfaces same", KeyIfaces, map[string]any{"a": []string{"1"}}, map[string]any{"a": []string{"1"}}, false},
		{"string exact", KeyArch, "a", "b", true},
	} {
		if got := Significant(c.key, c.prev, c.next); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}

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
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func fake(t *testing.T) *Reader {
	t.Helper()
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	return &Reader{
		StateDir:   "/state",
		DTModel:    write("model", "Raspberry Pi 4 Model B\x00"),
		CPUInfo:    write("cpuinfo", "processor\t: 0\nmodel name\t: AMD Ryzen 9 7950X3D 16-Core Processor\nmodel name\t: second\n"),
		UptimeFile: write("uptime", "47129088.341 1483510936.17\n"),
		GOARCH:     "amd64", PtrBits: 64,
		Uname: func() (Uname, error) {
			return Uname{"Linux", "5.15.0-140-generic", "#150-Ubuntu SMP", "f766e388a3f8", "x86_64"}, nil
		},
		Sysinfo: func() (Sysinfo, error) {
			return Sysinfo{
				Uptime: 47129088, Loads: [3]uint64{11808, 20384, 101792},
				Totalram: 134124568576, Freeram: 41356128256, Sharedram: 68685824, Bufferram: 4618690560,
				Procs: 6398, MemUnit: 1,
			}, nil
		},
		Now: func() (int64, int64, error) { return 1795469949, 366965, nil },
		Statfs: func(p string) (Statfs, error) {
			if p != "/state" {
				return Statfs{}, errors.New("wrong path")
			}
			return Statfs{Bsize: 4096, Blocks: 1000, Bfree: 250}, nil
		},
		Interfaces: func() ([]Iface, error) {
			return []Iface{
				{Name: "eth0", HW: []byte{0x3e, 0x42, 0xc6, 0x07, 0x29, 0xe7}, IPs: []IP{{"172.17.0.3", true}}},
				{Name: "lo", HW: make([]byte, 6), IPs: []IP{{"127.0.0.1", true}, {"::1", false}}},
				{Name: "tun0", HW: []byte{1, 2, 3, 4}},
				{Name: "lxcbr0", IPs: []IP{{"fe80::8801:d5ff:fef0:75e2%lxcbr0", false}}},
			}, nil
		},
	}
}

func js(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestStaticShapes(t *testing.T) {
	m := fake(t).Static()
	if m[KeyArch] != "x86_64/64/EL" || m[KeyDTModel] != "Raspberry Pi 4 Model B" || m[KeyCPUModel] != "AMD Ryzen 9 7950X3D 16-Core Processor" {
		t.Fatalf("%v", m)
	}
	want := `{"kernel.name":"Linux","kernel.release":"5.15.0-140-generic","kernel.version":"#150-Ubuntu SMP","machine":"x86_64","node.name":"f766e388a3f8"}`
	if got := js(t, m[KeyUname]); got != want {
		t.Fatalf("uname %s", got)
	}
}

func TestMissingFilesAreEmpty(t *testing.T) {
	r := fake(t)
	r.DTModel, r.CPUInfo = "/nonexistent/a", "/nonexistent/b"
	m := r.Static()
	if m[KeyDTModel] != "" || m[KeyCPUModel] != "" {
		t.Fatalf("%v", m)
	}
}

func TestArchNames(t *testing.T) {
	for _, c := range []struct {
		goarch string
		bits   int
		want   string
	}{
		{"amd64", 64, "x86_64/64/EL"}, {"arm64", 64, "aarch64/64/EL"}, {"arm", 32, "arm/32/EL"},
		{"mips", 32, "mips/32/EB"}, {"mipsle", 32, "mips/32/EL"}, {"riscv64", 64, "unknown/64/EL"}, {"s390x", 64, "unknown/64/EB"},
	} {
		r := &Reader{GOARCH: c.goarch, PtrBits: c.bits}
		if got := r.arch(); got != c.want {
			t.Errorf("%s: %s, want %s", c.goarch, got, c.want)
		}
	}
}

func TestDynamicShapes(t *testing.T) {
	m := fake(t).Dynamic()
	golden := map[string]string{
		KeyTime:    `{"timeval":{"tv_sec":1795469949,"tv_usec":366965},"timezone":{"tz_dsttime":0,"tz_minuteswest":0}}`,
		KeySysinfo: `{"bufferram":4618690560,"freehigh":0,"freeram":41356128256,"freeswap":0,"idle":1483510936.17,"loads.0":11808,"loads.1":20384,"loads.2":101792,"mem_unit":1,"procs":6398,"sharedram":68685824,"totalhigh":0,"totalram":134124568576,"totalswap":0,"uptime":47129088.34}`,
		KeyStorage: `{"free":1024000,"real_free":1024000,"reserved":0,"total":4096000}`,
		KeyIfaces:  `{"eth0.ipv4":["172.17.0.3"],"eth0.mac":["3e:42:c6:07:29:e7"],"lo.ipv4":["127.0.0.1"],"lo.ipv6":["::1"],"lxcbr0.ipv6":["fe80::8801:d5ff:fef0:75e2%lxcbr0"]}`,
	}
	for k, want := range golden {
		if got := js(t, m[k]); got != want {
			t.Errorf("%s:\n got %s\nwant %s", k, got, want)
		}
	}
}

func TestSysinfoWithoutProcUptime(t *testing.T) {
	r := fake(t)
	r.UptimeFile = "/nonexistent/uptime"
	si := r.Dynamic()[KeySysinfo].(map[string]any)
	if _, ok := si["idle"]; ok || js(t, si["uptime"]) != "47129088.00" {
		t.Fatalf("%v", si)
	}
}

func TestUnreadableFactsAreLeftOut(t *testing.T) {
	r := fake(t)
	r.Now = func() (int64, int64, error) { return 0, 0, errors.New("x") }
	r.Statfs = func(string) (Statfs, error) { return Statfs{}, errors.New("x") }
	r.Sysinfo = func() (Sysinfo, error) { return Sysinfo{}, errors.New("x") }
	r.Interfaces = func() ([]Iface, error) { return nil, errors.New("x") }
	if m := r.Dynamic(); len(m) != 0 {
		t.Fatalf("%v", m)
	}
}

// The real readers run on the test host: only their shape is checked.
func TestRealReaders(t *testing.T) {
	r := New(t.TempDir())
	m := r.Dynamic()
	for _, k := range []string{KeyTime, KeySysinfo, KeyStorage, KeyIfaces} {
		if m[k] == nil {
			t.Errorf("%s is missing", k)
		}
	}
	if len(r.Static()) != 4 {
		t.Fatalf("static: %v", r.Static())
	}
}

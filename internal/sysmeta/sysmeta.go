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

// Package sysmeta reads the system facts the agent publishes as device-meta,
// in the same keys and shapes Pantavisor uses, and says which changes are
// worth sending to the Hub.
package sysmeta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// Device-meta keys of the system facts.
const (
	KeyArch     = "pantavisor.arch"
	KeyDTModel  = "pantavisor.dtmodel"
	KeyCPUModel = "pantavisor.cpumodel"
	KeyUname    = "pantavisor.uname"
	KeyTime     = "time"
	KeySysinfo  = "sysinfo"
	KeyStorage  = "storage"
	KeyIfaces   = "interfaces"
)

// Uname is what uname(2) says.
type Uname struct{ Sysname, Release, Version, Nodename, Machine string }

// Sysinfo is what sysinfo(2) says, each field widened.
type Sysinfo struct {
	Uptime                                   int64
	Loads                                    [3]uint64
	Totalram, Freeram, Sharedram, Bufferram  uint64
	Totalswap, Freeswap, Totalhigh, Freehigh uint64
	Procs, MemUnit                           uint64
}

// Statfs is the part of statfs(2) the storage key uses.
type Statfs struct{ Bsize, Blocks, Bfree uint64 }

// Iface is a network interface with its hardware and IP addresses.
type Iface struct {
	Name string
	HW   []byte
	IPs  []IP
}

// IP is one address of an interface; V4 is false for IPv6.
type IP struct {
	Text string
	V4   bool
}

// Reader reads the facts. Every source is a field so tests can replace it.
type Reader struct {
	StateDir   string
	DTModel    string // /proc/device-tree/model
	CPUInfo    string // /proc/cpuinfo
	UptimeFile string // /proc/uptime
	GOARCH     string
	PtrBits    int

	Uname      func() (Uname, error)
	Sysinfo    func() (Sysinfo, error)
	Now        func() (sec, usec int64, err error)
	Statfs     func(path string) (Statfs, error)
	Interfaces func() ([]Iface, error)
}

// New is a reader of this machine; stateDir is where storage is measured.
func New(stateDir string) *Reader {
	return &Reader{
		StateDir: stateDir, DTModel: "/proc/device-tree/model", CPUInfo: "/proc/cpuinfo", UptimeFile: "/proc/uptime",
		GOARCH: goarch, PtrBits: strconv.IntSize,
		Uname: sysUname, Sysinfo: sysSysinfo, Now: sysNow, Statfs: sysStatfs, Interfaces: sysInterfaces,
	}
}

// Static is the facts that only change with a reboot or an update.
func (r *Reader) Static() map[string]any {
	m := map[string]any{
		KeyArch:     r.arch(),
		KeyDTModel:  r.dtModel(),
		KeyCPUModel: r.cpuModel(),
	}
	if u, err := r.Uname(); err == nil {
		m[KeyUname] = map[string]any{
			"kernel.name": u.Sysname, "kernel.release": u.Release, "kernel.version": u.Version,
			"node.name": u.Nodename, "machine": u.Machine,
		}
	}
	return m
}

// Dynamic is the facts that move while the system runs. A fact that cannot be
// read is left out.
func (r *Reader) Dynamic() map[string]any {
	m := map[string]any{}
	if sec, usec, err := r.Now(); err == nil {
		// Linux keeps no time zone in the kernel, so it is 0 and 0 as on Pantavisor
		m[KeyTime] = map[string]any{
			"timeval":  map[string]any{"tv_sec": sec, "tv_usec": usec},
			"timezone": map[string]any{"tz_minuteswest": 0, "tz_dsttime": 0},
		}
	}
	if v, ok := r.sysinfo(); ok {
		m[KeySysinfo] = v
	}
	if s, err := r.Statfs(r.StateDir); err == nil {
		total, free := s.Bsize*s.Blocks, s.Bsize*s.Bfree
		const reserved = 0 // the agent has no garbage collector reserve
		m[KeyStorage] = map[string]any{"total": total, "free": free, "reserved": uint64(reserved), "real_free": free - reserved}
	}
	if ifs, err := r.Interfaces(); err == nil {
		m[KeyIfaces] = interfaces(ifs)
	}
	return m
}

func (r *Reader) arch() string {
	endian := "EB"
	if littleEndian[r.GOARCH] {
		endian = "EL"
	}
	name, ok := archNames[r.GOARCH]
	if !ok {
		name = "unknown"
	}
	return fmt.Sprintf("%s/%d/%s", name, r.PtrBits, endian)
}

// archNames maps Go's names to the ones Pantavisor builds in.
var archNames = map[string]string{
	"arm": "arm", "arm64": "aarch64", "amd64": "x86_64",
	"mips": "mips", "mipsle": "mips", "mips64": "mips", "mips64le": "mips",
}

var littleEndian = map[string]bool{
	"386": true, "amd64": true, "arm": true, "arm64": true, "riscv64": true, "loong64": true,
	"mipsle": true, "mips64le": true, "ppc64le": true, "wasm": true,
}

func (r *Reader) dtModel() string {
	b, err := os.ReadFile(r.DTModel) //nolint:gosec // G304: a proc path
	if err != nil {
		return ""
	}
	return string(bytes.TrimRight(b, "\x00\n"))
}

func (r *Reader) cpuModel() string {
	b, err := os.ReadFile(r.CPUInfo) //nolint:gosec // G304: a proc path
	if err != nil {
		return ""
	}
	const prefix = "model name\t: "
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, prefix); ok {
			return v
		}
	}
	return ""
}

func (r *Reader) sysinfo() (map[string]any, bool) {
	si, err := r.Sysinfo()
	if err != nil {
		return nil, false
	}
	m := map[string]any{}
	uptime, idle, hasIdle := r.procUptime()
	if !hasIdle {
		uptime = float64(si.Uptime)
	}
	m["uptime"] = fixed(uptime)
	if hasIdle {
		m["idle"] = fixed(idle)
	}
	for i, l := range si.Loads {
		m["loads."+strconv.Itoa(i)] = l
	}
	for k, v := range map[string]uint64{
		"totalram": si.Totalram, "freeram": si.Freeram, "sharedram": si.Sharedram, "bufferram": si.Bufferram,
		"totalswap": si.Totalswap, "freeswap": si.Freeswap, "procs": si.Procs,
		"totalhigh": si.Totalhigh, "freehigh": si.Freehigh, "mem_unit": si.MemUnit,
	} {
		m[k] = v
	}
	return m, true
}

// procUptime reads uptime and idle seconds; idle is summed over all CPUs.
func (r *Reader) procUptime() (uptime, idle float64, ok bool) {
	b, err := os.ReadFile(r.UptimeFile) //nolint:gosec // G304: a proc path
	if err != nil {
		return 0, 0, false
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0, 0, false
	}
	u, err1 := strconv.ParseFloat(f[0], 64)
	i, err2 := strconv.ParseFloat(f[1], 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return u, i, true
}

// fixed is a number with two decimals, like Pantavisor prints it.
func fixed(v float64) json.Number { return json.Number(strconv.FormatFloat(v, 'f', 2, 64)) }

// interfaces groups addresses as "<name>.mac|ipv4|ipv6", by interface name.
func interfaces(ifs []Iface) map[string]any {
	out := map[string]any{}
	add := func(key, v string) {
		l, _ := out[key].([]string)
		out[key] = append(l, v)
	}
	for _, i := range ifs {
		if len(i.HW) == 6 && !bytes.Equal(i.HW, make([]byte, 6)) {
			h := i.HW
			add(i.Name+".mac", fmt.Sprintf("%02x:%02x:%02x:%02x:%02x:%02x", h[0], h[1], h[2], h[3], h[4], h[5]))
		}
		for _, ip := range i.IPs {
			if ip.V4 {
				add(i.Name+".ipv4", ip.Text)
			} else {
				add(i.Name+".ipv6", ip.Text)
			}
		}
	}
	return out
}

func charsToString[T ~int8 | ~uint8](c []T) string {
	b := make([]byte, 0, len(c))
	for _, x := range c {
		if x == 0 {
			break
		}
		b = append(b, byte(x))
	}
	return string(b)
}

func sysUname() (Uname, error) {
	var u syscall.Utsname
	if err := syscall.Uname(&u); err != nil {
		return Uname{}, err
	}
	return Uname{
		Sysname: charsToString(u.Sysname[:]), Release: charsToString(u.Release[:]), Version: charsToString(u.Version[:]),
		Nodename: charsToString(u.Nodename[:]), Machine: charsToString(u.Machine[:]),
	}, nil
}

func sysSysinfo() (Sysinfo, error) {
	var s syscall.Sysinfo_t
	if err := syscall.Sysinfo(&s); err != nil {
		return Sysinfo{}, err
	}
	return Sysinfo{
		Uptime:   int64(s.Uptime),
		Loads:    [3]uint64{uint64(s.Loads[0]), uint64(s.Loads[1]), uint64(s.Loads[2])},
		Totalram: uint64(s.Totalram), Freeram: uint64(s.Freeram), Sharedram: uint64(s.Sharedram), Bufferram: uint64(s.Bufferram),
		Totalswap: uint64(s.Totalswap), Freeswap: uint64(s.Freeswap), Totalhigh: uint64(s.Totalhigh), Freehigh: uint64(s.Freehigh),
		Procs: uint64(s.Procs), MemUnit: uint64(s.Unit),
	}, nil
}

func sysNow() (int64, int64, error) {
	var tv syscall.Timeval
	if err := syscall.Gettimeofday(&tv); err != nil {
		return 0, 0, err
	}
	return int64(tv.Sec), int64(tv.Usec), nil //nolint:unconvert // Sec is int32 on 32-bit systems
}

func sysStatfs(path string) (Statfs, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return Statfs{}, err
	}
	return Statfs{Bsize: uint64(st.Bsize), Blocks: uint64(st.Blocks), Bfree: uint64(st.Bfree)}, nil //nolint:gosec // G115: sizes are not negative
}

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
	"net"
	"runtime"
	"sort"
)

const goarch = runtime.GOARCH

// sysInterfaces lists the interfaces sorted by name, as Pantavisor groups them.
func sysInterfaces() ([]Iface, error) {
	list, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	out := make([]Iface, 0, len(list))
	for _, ni := range list {
		i := Iface{Name: ni.Name, HW: ni.HardwareAddr}
		addrs, _ := ni.Addrs()
		for _, a := range addrs {
			n, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			if v4 := n.IP.To4(); v4 != nil {
				i.IPs = append(i.IPs, IP{Text: v4.String(), V4: true})
				continue
			}
			text := n.IP.String()
			// getnameinfo prints the scope of link-local addresses
			if n.IP.IsLinkLocalUnicast() || n.IP.IsLinkLocalMulticast() {
				text += "%" + ni.Name
			}
			i.IPs = append(i.IPs, IP{Text: text})
		}
		out = append(out, i)
	}
	return out, nil
}

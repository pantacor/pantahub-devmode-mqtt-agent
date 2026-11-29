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

package wire

import (
	"context"
	"sort"
	"unicode/utf8"
)

// maxListed bounds the services device-meta names.
const maxListed = 64

// maxInstructions bounds the instructions device-meta carries. The Hub sets no
// limit on one device-meta key; this keeps the PATCH small.
const maxInstructions = 32 << 10

// DeviceMeta is what the device reports to the Hub as device-meta, and its
// SDK descriptor, both from describe: the devmode state, the image and its
// services. The system facts come from sysmeta. The keys start with
// pantavisor. for what the Hub already reads.
func (c *Connector) DeviceMeta(ctx context.Context) (meta, sdk map[string]any, err error) {
	d, e := c.Describe(ctx)
	if e != nil {
		return nil, nil, e
	}
	allowed := "0"
	if d.Devmode.Enabled {
		allowed = "1"
	}
	osMeta := map[string]any{"id": d.Platform.ID, "version_id": d.Platform.VersionID, "pretty_name": d.Platform.PrettyName}
	if d.Platform.Libc != "" {
		osMeta["libc"] = d.Platform.Libc
	}
	if d.Platform.Init != "" {
		osMeta["init"] = d.Platform.Init
	}
	meta = map[string]any{
		"pantavisor.devmode.allowed":     allowed,
		"pantavisor.revision":            d.Version(),
		"pantavisor.sdk.os":              osMeta,
		"pantavisor.sdk.services":        servicesMeta(d.Services, d.ServicesTotal, d.ServicesAllowlist),
		"pantavisor.sdk.devmode.folders": append([]string{}, d.Devmode.Folders...),
	}
	if d.Instructions != nil {
		text, cut := capInstructions(*d.Instructions, maxInstructions)
		meta["pantavisor.sdk.instructions"] = text
		if cut || d.InstructionsTruncated {
			meta["pantavisor.sdk.instructions.truncated"] = "1"
		}
	}
	if d.Devmode.Active {
		meta["pantavisor.devmode"] = devmodeRevision
	}
	return meta, d.SDKDescriptor(), nil
}

// servicesMeta is the full count and a bounded list by name: all the services
// when the config limits them, else those that are not stopped.
func servicesMeta(all []serviceState, total int, allowlist bool) map[string]any {
	list := []map[string]any{}
	for _, s := range all {
		st := hubStatus(s.State)
		if !allowlist && (st == StatusStopped || st == StatusUnknown) {
			continue
		}
		list = append(list, map[string]any{"name": s.Name, "state": st})
	}
	sort.Slice(list, func(i, j int) bool { return list[i]["name"].(string) < list[j]["name"].(string) })
	if len(list) > maxListed {
		list = list[:maxListed]
	}
	return map[string]any{"count": max(total, len(all)), "list": list}
}

// capInstructions cuts text to at most max bytes without splitting a character.
func capInstructions(text string, max int) (string, bool) {
	if len(text) <= max {
		return text, false
	}
	n := max
	for n > 0 && !utf8.RuneStart(text[n]) {
		n--
	}
	return text[:n], true
}

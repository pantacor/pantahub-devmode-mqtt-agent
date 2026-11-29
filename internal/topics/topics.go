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

// Package topics is the Pantahub MQTT topic contract, device side.
//
// Every topic a device may touch lives under ph/v1/dev/<device-id>/, which
// lets the broker authorize by string prefix alone. The v1 segment versions
// the payload schemas.
package topics

// Prefix starts every topic of a device.
const Prefix = "ph/v1/dev/"

// Hub -> device.
const Commands = "commands"

// Device -> Hub.
const (
	DeviceMeta = "device-meta"
	// Status is the device's liveness, retained; also its MQTT last will.
	Status = "status"
	// CommandsResult answers a command received on Commands.
	CommandsResult = "commands/result"
)

// Status payloads. The Hub's bridge turns them into the device-meta keys
// pantahub.mqtt.connected / pantahub.mqtt.status-time.
const (
	StatusOnline  = `{"online":true,"status":"online"}`
	StatusOffline = `{"online":false,"status":"offline"}`
)

// Topic builds ph/v1/dev/<device-id>/<suffix>.
func Topic(deviceID, suffix string) string {
	return Prefix + deviceID + "/" + suffix
}

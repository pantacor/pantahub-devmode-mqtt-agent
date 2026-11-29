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

// Package state keeps the agent's small files in its state folder.
package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

// Files in the state folder.
const (
	CredsFile    = "credentials.json"
	DeviceIDFile = "device-id"
	SeenFile     = "commands-seen"
)

// Dir is the agent state directory.
type Dir string

// Path is the path of a file in the folder.
func (d Dir) Path(name string) string { return filepath.Join(string(d), name) }

// WriteAtomic writes name via a temporary file and rename, mode 0600.
func (d Dir) WriteAtomic(name string, data []byte) error {
	if err := os.MkdirAll(string(d), 0o700); err != nil {
		return err
	}
	return WriteFileAtomic(d.Path(name), data, 0o600)
}

// WriteFileAtomic replaces path with data so that a power cut leaves either
// the old content or the new one: write a temporary file next to it, fsync
// it, rename it over path, then fsync the directory so the rename itself is
// on disk. Without the fsyncs a rename can reach the disk before the data,
// leaving an empty file where credentials used to be.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	// Cleanup on the error paths: the error that matters is the one
	// returned. Removing is a no-op once renamed.
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err := writeSynced(tmp, data, perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return SyncDir(dir)
}

func writeSynced(f *os.File, data []byte, perm os.FileMode) error {
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Chmod(perm); err != nil {
		return err
	}
	return f.Sync()
}

// SyncDir fsyncs a directory, so a rename or creation in it is on disk.
func SyncDir(dir string) error {
	d, err := os.Open(dir) //nolint:gosec // G304: a directory the agent owns
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close() // the error that matters is the sync's
		return err
	}
	return d.Close()
}

// Read returns the file content, or nil when absent.
func (d Dir) Read(name string) []byte {
	data, err := os.ReadFile(d.Path(name)) //nolint:gosec // G304: the agent's own folder
	if err != nil {
		return nil
	}
	return data
}

// Creds are the device credentials obtained by registering.
type Creds struct {
	Prn    string `json:"prn"`
	Secret string `json:"secret"`
}

// StoreCreds saves the credentials, mode 0600.
func (d Dir) StoreCreds(c Creds) error {
	b, _ := json.Marshal(c)
	return d.WriteAtomic(CredsFile, b)
}

// LoadCreds returns ok=false when absent or incomplete.
func (d Dir) LoadCreds() (Creds, bool) {
	var c Creds
	data := d.Read(CredsFile)
	if data == nil || json.Unmarshal(data, &c) != nil || c.Prn == "" || c.Secret == "" {
		return Creds{}, false
	}
	return c, true
}

// DeviceID extracts the device id from a device PRN ("prn:::devices:/<id>").
func DeviceID(prn string) string {
	i := strings.LastIndexByte(prn, '/')
	if i < 0 {
		return ""
	}
	return prn[i+1:]
}

// LoadSeenCommands returns the executed command ids, oldest first.
func (d Dir) LoadSeenCommands() []string {
	var out []string
	for _, l := range strings.Split(string(d.Read(SeenFile)), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			out = append(out, l)
		}
	}
	return out
}

// StoreSeenCommands saves the executed command ids.
func (d Dir) StoreSeenCommands(ids []string) error {
	return d.WriteAtomic(SeenFile, []byte(strings.Join(ids, "\n")+"\n"))
}

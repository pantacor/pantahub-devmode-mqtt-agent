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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
)

// maxTreeBytes is the largest tar GET_TREE hands out.
const maxTreeBytes = 1 << 30

// getTree measures a folder as a tar (no put_url), or uploads the tar it
// measured (with sha256, size and put_url), like GET_FILE with hash_only and
// then with put_url. vibe-ops writes the tar to a file in the temp folder,
// which is removed when the command ends.
func (c *Connector) getTree(cl *call) (reply, *Error) {
	var a struct {
		Path   string `json:"path"`
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
		ToURL  string `json:"to_url"`
		PutURL string `json:"put_url"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if a.ToURL == "" {
		a.ToURL = a.PutURL
	}
	if a.ToURL != "" && (!isSHA(a.SHA256) || a.Size < 0 || a.Size > maxTreeBytes) {
		return reply{}, errf(CodeInvalidArgument, "an upload needs sha256, a size within %d and put_url", int64(maxTreeBytes))
	}
	if err := os.MkdirAll(c.tempDir, 0o700); err != nil {
		return reply{}, errf(CodeInternal, "%v", err)
	}
	f, err := os.CreateTemp(c.tempDir, "tree-*.tar")
	if err != nil {
		return reply{}, errf(CodeInternal, "%v", err)
	}
	defer func() { _ = os.Remove(f.Name()) }()
	defer func() { _ = f.Close() }()
	var made struct {
		Skipped int `json:"skipped"`
	}
	if e := c.do(cl.ctx, "tree", map[string]any{"path": cleanPath(a.Path), "file": f.Name()}, &made); e != nil {
		return reply{}, e
	}
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return reply{}, retryable(errf(CodeInternal, "reading the folder failed: %v", err))
	}
	if size > maxTreeBytes {
		return reply{}, errf(CodeTooLarge, "the folder is larger than %d bytes", int64(maxTreeBytes))
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if a.ToURL == "" {
		return reply{result: map[string]any{"size": size, "sha256": sum, "skipped": made.Skipped}}, nil
	}
	if sum != a.SHA256 || size != a.Size {
		return reply{}, retryable(errf(CodeChangedDuringRead, "the folder changed while it was uploaded"))
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return reply{}, errf(CodeInternal, "%v", err)
	}
	uctx, cancel := context.WithTimeout(c.bg, uploadTimeout(size))
	defer cancel()
	if err := c.objects.UploadObject(uctx, a.ToURL, f, size); err != nil {
		var we *Error
		if errors.As(err, &we) {
			return reply{}, we
		}
		return reply{}, retryable(errf(CodeInternal, "upload failed: %v", err))
	}
	return reply{result: map[string]any{"size": size, "sha256": sum, "skipped": made.Skipped}}, nil
}

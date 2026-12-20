// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package state

import (
	"os"
	"os/exec"
	"testing"

	pkgstate "gvisor.dev/gvisor/pkg/state"
)

// TestPrepareSaveComputesSchemaFingerprint checks that a save prepares the
// state encoder's schema fingerprint before its pause, live or not, in a
// process that has neither saved nor loaded a checkpoint yet (a child of the
// test, so that no other test computed it first): the first save of a
// sandbox does not compute it with its tasks paused.
func TestPrepareSaveComputesSchemaFingerprint(t *testing.T) {
	if live := os.Getenv("PREPARE_SAVE_CHILD"); live != "" {
		prepareSave(live == "live")
		if pkgstate.PrepareSchemaFingerprint() {
			t.Fatalf("the schema fingerprint was still to compute after prepareSave(%s)", live)
		}
		return
	}
	for _, live := range []string{"live", "stopping"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestPrepareSaveComputesSchemaFingerprint$", "-test.v")
		cmd.Env = append(os.Environ(), "PREPARE_SAVE_CHILD="+live)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s save: %v\n%s", live, err, out)
		}
	}
}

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

import "testing"

// TestPrepareSchemaFingerprint checks that PrepareSchemaFingerprint computes
// the fingerprint, as schemaFingerprint does, and only once.
func TestPrepareSchemaFingerprint(t *testing.T) {
	fingerprint.Store(0)
	defer fingerprint.Store(0)
	if !PrepareSchemaFingerprint() {
		t.Fatalf("PrepareSchemaFingerprint computed nothing with no fingerprint computed")
	}
	f := fingerprint.Load()
	if f == 0 || f != schemaFingerprint() {
		t.Fatalf("fingerprint %#x after PrepareSchemaFingerprint, want %#x", f, schemaFingerprint())
	}
	if PrepareSchemaFingerprint() {
		t.Errorf("PrepareSchemaFingerprint computed the fingerprint again")
	}
}

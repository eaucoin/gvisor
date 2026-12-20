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
	"time"

	"gvisor.dev/gvisor/pkg/log"
	pkgstate "gvisor.dev/gvisor/pkg/state"
)

// prepareSave does, as a save starts and its tasks still run, what the save
// would otherwise do with them paused.
//
// The state encoder hashes the schemas of every registered type once per
// process, at its first save or load: a sandbox that has not been restored
// from a checkpoint pays it at its first save, a few milliseconds, as the save
// writes the CPU features in its pause. A save that resumes its tasks (live)
// also collects the sandbox's garbage first: see pauseCollector.
func prepareSave(live bool) {
	start := time.Now()
	if pkgstate.PrepareSchemaFingerprint() {
		log.Infof("Prepared the state encoder's schema fingerprint before the save, tasks running, in %v.", time.Since(start))
	}
	if live {
		collectBeforeLiveSave()
	}
}

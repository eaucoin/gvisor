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

package dockerutil

import (
	"context"
	"flag"
	"strconv"
	"testing"
)

// totalShards is the number of shards that the tests simulate.
const totalShards = 8

// shardLogger is a testutil.Logger with a fixed name. It records calls to
// Skipf, and does not end the test.
type shardLogger struct {
	name    string
	skipped bool
}

// Name implements testutil.Logger.Name.
func (l *shardLogger) Name() string { return l.name }

// Logf implements testutil.Logger.Logf.
func (l *shardLogger) Logf(string, ...any) {}

// Skipf records that the constructor skipped the test.
func (l *shardLogger) Skipf(string, ...any) { l.skipped = true }

// constructors are the functions that apply the sharding by test name.
var constructors = []struct {
	name string
	call func(ctx context.Context, l *shardLogger)
}{
	{
		name: "MakeContainer",
		call: func(ctx context.Context, l *shardLogger) { MakeContainer(ctx, l) },
	},
	{
		name: "MakeContainerWithRuntime",
		call: func(ctx context.Context, l *shardLogger) { MakeContainerWithRuntime(ctx, l, "-suffix") },
	},
	{
		name: "MakeNativeContainer",
		call: func(ctx context.Context, l *shardLogger) { MakeNativeContainer(ctx, l) },
	},
}

// setFlag sets the named flag, and restores its value when the test ends.
func setFlag(t *testing.T, name, value string) {
	t.Helper()
	f := flag.Lookup(name)
	if f == nil {
		t.Fatalf("flag %q is not registered", name)
	}
	old := f.Value.String()
	if err := f.Value.Set(value); err != nil {
		t.Fatalf("cannot set flag %q to %q: %v", name, value, err)
	}
	t.Cleanup(func() {
		if err := f.Value.Set(old); err != nil {
			t.Errorf("cannot restore flag %q to %q: %v", name, old, err)
		}
	})
}

// runShards calls each constructor one time for each shard. It returns the
// number of shards on which each constructor did not skip its test.
func runShards(t *testing.T) map[string]int {
	t.Helper()
	// The constructors only make a client. This socket does not exist, so
	// they cannot reach a Docker daemon.
	t.Setenv("DOCKER_HOST", "unix://"+t.TempDir()+"/docker.sock")
	setFlag(t, "total_partitions", strconv.Itoa(totalShards))
	kept := make(map[string]int)
	for shard := 1; shard <= totalShards; shard++ {
		setFlag(t, "partition", strconv.Itoa(shard))
		for _, c := range constructors {
			l := &shardLogger{name: c.name}
			c.call(context.Background(), l)
			if !l.skipped {
				kept[c.name]++
			}
		}
	}
	return kept
}

// TestNameSharding checks that each constructor keeps its test on exactly one
// shard by default.
func TestNameSharding(t *testing.T) {
	kept := runShards(t)
	for _, c := range constructors {
		if got := kept[c.name]; got != 1 {
			t.Errorf("%s kept its test on %d of %d shards, want 1", c.name, got, totalShards)
		}
	}
}

// TestDisableNameSharding checks that each constructor keeps its test on all
// shards after a call to DisableNameSharding.
func TestDisableNameSharding(t *testing.T) {
	old := nameShardingDisabled.Load()
	DisableNameSharding()
	t.Cleanup(func() { nameShardingDisabled.Store(old) })
	kept := runShards(t)
	for _, c := range constructors {
		if got := kept[c.name]; got != totalShards {
			t.Errorf("%s kept its test on %d of %d shards, want %d", c.name, got, totalShards, totalShards)
		}
	}
}

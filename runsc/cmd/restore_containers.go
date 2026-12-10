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

package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/google/subcommands"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"gvisor.dev/gvisor/runsc/cmd/util"
	"gvisor.dev/gvisor/runsc/config"
	"gvisor.dev/gvisor/runsc/container"
	"gvisor.dev/gvisor/runsc/flag"
)

// RestoreContainers implements subcommands.Command for the
// "restore-containers" command.
type RestoreContainers struct {
	containerLoader
}

// Name implements subcommands.Command.Name.
func (*RestoreContainers) Name() string {
	return "restore-containers"
}

// Synopsis implements subcommands.Command.Synopsis.
func (*RestoreContainers) Synopsis() string {
	return "print the containers that a sandbox being restored can restore"
}

// Usage implements subcommands.Command.Usage.
func (*RestoreContainers) Usage() string {
	return `restore-containers [flags] <container id> - print the names of the
containers that the checkpoint that the container's sandbox was restored from
holds, those that runsc restore can restore into it, as
{"containers": [NAME...]}, sorted: a container of another name is not the
checkpoint's. The sandbox answers from the checkpoint it read as its root
container was restored, as long as it runs, so nothing reads the checkpoint
again. It fails where the sandbox was not restored from a checkpoint.
`
}

// SetFlags implements subcommands.Command.SetFlags.
func (*RestoreContainers) SetFlags(*flag.FlagSet) {}

// FetchSpec implements util.SubCommand.FetchSpec.
func (rc *RestoreContainers) FetchSpec(conf *config.Config, f *flag.FlagSet) (string, *specs.Spec, error) {
	c, err := rc.loadContainer(conf, f, container.LoadOpts{ReadOnly: true})
	if err != nil {
		return "", nil, fmt.Errorf("loading container: %w", err)
	}
	return c.ID, c.Spec, nil
}

// Execute implements subcommands.Command.Execute.
func (rc *RestoreContainers) Execute(_ context.Context, f *flag.FlagSet, args ...any) subcommands.ExitStatus {
	if f.NArg() != 1 {
		f.Usage()
		return subcommands.ExitUsageError
	}
	conf := args[0].(*config.Config)

	// Read only: the restore of another container of the sandbox may be
	// under way.
	c, err := rc.loadContainer(conf, f, container.LoadOpts{ReadOnly: true})
	if err != nil {
		util.Fatalf("loading container: %v", err)
	}
	names, err := c.RestoreContainers()
	if err != nil {
		util.Fatalf("%v", err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(struct {
		Containers []string `json:"containers"`
	}{names}); err != nil {
		util.Fatalf("writing the result: %v", err)
	}
	return subcommands.ExitSuccess
}

// Copyright 2018 The gVisor Authors.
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
	"fmt"

	"github.com/google/subcommands"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"gvisor.dev/gvisor/runsc/client"
	"gvisor.dev/gvisor/runsc/cmd/util"
	"gvisor.dev/gvisor/runsc/config"
	"gvisor.dev/gvisor/runsc/container"
	"gvisor.dev/gvisor/runsc/flag"
	"gvisor.dev/gvisor/runsc/sandbox"
)

// Resume implements subcommands.Command for the "resume" command.
type Resume struct {
	saveRestoreReason string
}

// Name implements subcommands.Command.Name.
func (*Resume) Name() string {
	return "resume"
}

// Synopsis implements subcommands.Command.Synopsis.
func (*Resume) Synopsis() string {
	return "Resume unpauses a paused container"
}

// Usage implements subcommands.Command.Usage.
func (*Resume) Usage() string {
	return "resume <container id> - resume a paused container.\n"
}

// SetFlags implements subcommands.Command.SetFlags.
func (r *Resume) SetFlags(f *flag.FlagSet) {
	f.StringVar(&r.saveRestoreReason, "save-restore-reason", "", "for the first resume of a container restored paused, why it stopped before it was restored: one line, which the restore's request to a save/restore socket tells after its mode (runsc checkpoint --save-restore-exec-socket).")
}

// FetchSpec implements util.SubCommand.FetchSpec.
func (r *Resume) FetchSpec(conf *config.Config, f *flag.FlagSet) (string, *specs.Spec, error) {
	if f.NArg() < 1 {
		f.Usage()
		return "", nil, fmt.Errorf("a container-id is required")
	}
	id := f.Arg(0)
	spec, err := client.New(conf).Spec(context.Background(), id)
	if err != nil {
		return "", nil, err
	}
	return id, spec, nil
}

// Execute implements subcommands.Command.Execute.
func (r *Resume) Execute(ctx context.Context, f *flag.FlagSet, args ...any) subcommands.ExitStatus {
	if f.NArg() != 1 {
		f.Usage()
		return subcommands.ExitUsageError
	}

	conf := args[0].(*config.Config)

	cont, err := client.New(conf).Load(ctx, f.Arg(0), container.LoadOpts{})
	if err != nil {
		util.Fatalf("loading container: %v", err)
	}

	if err := cont.ResumeWithOpts(sandbox.ResumeOpts{SaveRestoreReason: r.saveRestoreReason}); err != nil {
		util.Fatalf("resume failed: %v", err)
	}

	return subcommands.ExitSuccess
}

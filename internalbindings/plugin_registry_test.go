package internalbindings_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/internalbindings"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

var errRegistryStop = errors.New("stop before polling or replay")

type clientPluginBase = client.PluginBase
type workerPluginBase = worker.PluginBase

type registryPlugin struct {
	clientPluginBase
	workerPluginBase
	start  func(worker.PluginStartWorkerOptions)
	replay func(worker.PluginReplayWorkflowOptions)
}

func (*registryPlugin) Name() string { return "registry-test" }
func (p *registryPlugin) StartWorker(_ context.Context, o worker.PluginStartWorkerOptions, _ func(context.Context, worker.PluginStartWorkerOptions) error) error {
	p.start(o)
	return errRegistryStop
}
func (p *registryPlugin) ReplayWorkflow(_ context.Context, o worker.PluginReplayWorkflowOptions, _ func(context.Context, worker.PluginReplayWorkflowOptions) error) error {
	p.replay(o)
	return errRegistryStop
}

type workerRegistry struct {
	worker.Worker
	calls int
}

func (r *workerRegistry) RegisterWorkflowWithOptions(fn any, o workflow.RegisterOptions) {
	r.calls++
	r.Worker.RegisterWorkflowWithOptions(fn, o)
}

type replayRegistry struct {
	worker.WorkflowReplayer
	calls int
}

func (r *replayRegistry) RegisterWorkflowWithOptions(fn any, o workflow.RegisterOptions) {
	r.calls++
	r.WorkflowReplayer.RegisterWorkflowWithOptions(fn, o)
}
func registryWorkflow(workflow.Context) error { return nil }

func TestWorkerPluginRegistryOverride(t *testing.T) {
	for _, inherited := range []bool{false, true} {
		for _, override := range []bool{false, true} {
			t.Run(map[bool]string{false: "explicit", true: "inherited"}[inherited]+map[bool]string{false: "/default", true: "/override"}[override], func(t *testing.T) {
				p := &registryPlugin{}
				co := client.Options{}
				wo := worker.Options{}
				if inherited {
					co.Plugins = []client.Plugin{p}
				} else {
					wo.Plugins = []worker.Plugin{p}
				}
				c, err := client.NewLazyClient(co)
				require.NoError(t, err)
				defer c.Close()
				w := worker.New(c, "registry-test", wo)
				r := &workerRegistry{Worker: w}
				p.start = func(o worker.PluginStartWorkerOptions) {
					if override {
						require.Same(t, r, o.WorkerRegistry)
					} else {
						require.Same(t, w, o.WorkerRegistry)
					}
					o.WorkerRegistry.RegisterWorkflowWithOptions(registryWorkflow, workflow.RegisterOptions{})
				}
				require.True(t, internalbindings.SetWorkerPluginRegistry(w, r))
				if !override {
					require.True(t, internalbindings.SetWorkerPluginRegistry(w, nil))
				}
				require.ErrorIs(t, w.Start(), errRegistryStop)
				require.Equal(t, map[bool]int{false: 0, true: 1}[override], r.calls)
			})
		}
	}
	require.False(t, internalbindings.SetWorkerPluginRegistry(struct{}{}, nil))
}

func TestReplayerPluginRegistryOverride(t *testing.T) {
	for _, override := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "override"}[override], func(t *testing.T) {
			p := &registryPlugin{}
			r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{Plugins: []worker.Plugin{p}})
			require.NoError(t, err)
			wrapped := &replayRegistry{WorkflowReplayer: r}
			p.replay = func(o worker.PluginReplayWorkflowOptions) {
				if override {
					require.Same(t, wrapped, o.WorkflowReplayRegistry)
				} else {
					require.Same(t, r, o.WorkflowReplayRegistry)
				}
				o.WorkflowReplayRegistry.RegisterWorkflowWithOptions(registryWorkflow, workflow.RegisterOptions{})
			}
			require.True(t, internalbindings.SetReplayerPluginRegistry(r, wrapped))
			if !override {
				require.True(t, internalbindings.SetReplayerPluginRegistry(r, nil))
			}
			require.ErrorIs(t, r.ReplayWorkflowHistory(nil, &historypb.History{}), errRegistryStop)
			require.Equal(t, map[bool]int{false: 0, true: 1}[override], wrapped.calls)
		})
	}
	require.False(t, internalbindings.SetReplayerPluginRegistry(struct{}{}, nil))
}

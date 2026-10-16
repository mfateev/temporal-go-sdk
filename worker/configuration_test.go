package worker_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

type configurationOnly struct{}

func (configurationOnly) GetConfiguration() worker.WorkerConfiguration {
	return worker.WorkerConfiguration{}
}

var _ worker.WorkerConfigurationProvider = configurationOnly{}

type configurationInterceptor struct {
	interceptor.WorkerInterceptorBase
	interceptor.ClientInterceptorBase
}

func TestWorkerConfiguration(t *testing.T) {
	first := &configurationInterceptor{}
	last := &configurationInterceptor{}
	inherited, err := temporal.NewSimplePlugin(temporal.SimplePluginOptions{
		Name: "inherited-configuration",
		ConfigureWorker: func(_ context.Context, o worker.PluginConfigureWorkerOptions) error {
			o.WorkerOptions.WorkflowPanicPolicy = worker.FailWorkflow
			o.WorkerOptions.DisableRegistrationAliasing = false
			return nil
		},
	})
	require.NoError(t, err)
	explicit, err := temporal.NewSimplePlugin(temporal.SimplePluginOptions{
		Name: "explicit-configuration",
		ConfigureWorker: func(_ context.Context, o worker.PluginConfigureWorkerOptions) error {
			o.WorkerOptions.WorkflowPanicPolicy = worker.BlockWorkflow
			o.WorkerOptions.DisableRegistrationAliasing = true
			o.WorkerOptions.Interceptors = append(o.WorkerOptions.Interceptors, last)
			return nil
		},
	})
	require.NoError(t, err)
	c, err := client.NewLazyClient(client.Options{
		Identity:     "client-identity",
		Interceptors: []interceptor.ClientInterceptor{first},
		Plugins:      []client.Plugin{inherited},
	})
	require.NoError(t, err)
	defer c.Close()
	eager := 5
	w := worker.New(c, "configuration-test", worker.Options{
		Plugins: []worker.Plugin{explicit},
		MaxEagerActivityReservationsPerWorkflowTask: &eager,
	})
	provider, ok := w.(worker.WorkerConfigurationProvider)
	require.True(t, ok)
	cfg := provider.GetConfiguration()
	require.Equal(t, worker.BlockWorkflow, cfg.WorkflowPanicPolicy)
	require.True(t, cfg.DisableRegistrationAliasing)
	require.Positive(t, cfg.MaxConcurrentActivityTaskPollers)
	require.NotNil(t, cfg.Tuner)
	require.Equal(t, "client-identity", cfg.Identity)
	require.Equal(t, []worker.Plugin{inherited, explicit}, cfg.Plugins)
	require.Equal(t, []interceptor.WorkerInterceptor{first, last}, cfg.Interceptors)
	require.Equal(t, 5, *cfg.MaxEagerActivityReservationsPerWorkflowTask)

	cfg.WorkflowPanicPolicy = worker.FailWorkflow
	cfg.Plugins[0] = nil
	cfg.Interceptors[0] = nil
	*cfg.MaxEagerActivityReservationsPerWorkflowTask = 99
	again := provider.GetConfiguration()
	require.Equal(t, worker.BlockWorkflow, again.WorkflowPanicPolicy)
	require.Same(t, inherited, again.Plugins[0])
	require.Same(t, first, again.Interceptors[0])
	require.Equal(t, 5, *again.MaxEagerActivityReservationsPerWorkflowTask)

}

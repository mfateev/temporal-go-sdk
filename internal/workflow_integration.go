package internal

import (
	"github.com/nexus-rpc/sdk-go/nexus"

	failurepb "go.temporal.io/api/failure/v1"
)

// GetLastFailureForIntegration returns borrowed, read-only history metadata.
func GetLastFailureForIntegration(env WorkflowEnvironment) *failurepb.Failure {
	return env.WorkflowInfo().lastFailure
}

// UseMemoDataConverterForIntegration records/reads the SDK's memo encoding flag.
// Call during a workflow task before serializing memo values outside the SDK.
func UseMemoDataConverterForIntegration(env WorkflowEnvironment) bool {
	return env.TryUse(SDKFlagMemoUserDCEncode)
}

// GetSearchAttributeUpdatesForIntegration copies values including nil/unset
// updates. GetUntypedValues intentionally omits those deletion markers.
func GetSearchAttributeUpdatesForIntegration(attributes SearchAttributes) map[SearchAttributeKey]any {
	values := make(map[SearchAttributeKey]any, len(attributes.untypedValue))
	for key, value := range attributes.untypedValue {
		if list, ok := value.([]string); ok {
			value = append([]string(nil), list...)
		}
		values[key] = value
	}
	return values
}

// WorkerPluginRegistry is the registration interface exposed to startup plugins.
//
// Exposed as: [go.temporal.io/sdk/internalbindings.WorkerPluginRegistry]
type WorkerPluginRegistry interface {
	RegisterWorkflowWithOptions(any, RegisterWorkflowOptions)
	RegisterDynamicWorkflow(any, DynamicRegisterWorkflowOptions)
	RegisterActivityWithOptions(any, RegisterActivityOptions)
	RegisterDynamicActivity(any, DynamicRegisterActivityOptions)
	RegisterNexusService(*nexus.Service)
}

// WorkflowReplayPluginRegistry is the registration interface exposed to replay plugins.
//
// Exposed as: [go.temporal.io/sdk/internalbindings.WorkflowReplayPluginRegistry]
type WorkflowReplayPluginRegistry interface {
	RegisterWorkflowWithOptions(any, RegisterWorkflowOptions)
	RegisterDynamicWorkflow(any, DynamicRegisterWorkflowOptions)
}

// SetWorkerPluginRegistryForIntegration installs a registry on a concrete SDK worker.
func SetWorkerPluginRegistryForIntegration(worker any, registry WorkerPluginRegistry) bool {
	w, ok := worker.(*AggregatedWorker)
	if ok {
		w.pluginRegistry = registry
	}
	return ok
}

// SetReplayerPluginRegistryForIntegration installs a registry on a concrete SDK replayer.
func SetReplayerPluginRegistryForIntegration(replayer any, registry WorkflowReplayPluginRegistry) bool {
	r, ok := replayer.(*WorkflowReplayer)
	if ok {
		r.pluginRegistry = registry
	}
	return ok
}

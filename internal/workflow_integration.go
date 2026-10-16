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

// SearchAttributeValue is one copied typed value, including nil deletion markers.
//
// Exposed as: [go.temporal.io/sdk/internalbindings.SearchAttributeValue]
type SearchAttributeValue struct {
	// Key identifies the attribute name and indexed value type.
	Key SearchAttributeKey
	// Value is copied; nil represents an unset update.
	Value any
}

// GetSearchAttributeUpdatesForIntegration returns values in canonical name/type
// order. No interface-keyed map iterator or application comparison is involved.
func GetSearchAttributeUpdatesForIntegration(attributes SearchAttributes) []SearchAttributeValue {
	values := make([]SearchAttributeValue, 0, len(attributes.untypedValue))
	for _, key := range attributes.orderedKeys() {
		value := attributes.untypedValue[key]
		if list, ok := value.([]string); ok {
			value = append([]string(nil), list...)
		}
		values = append(values, SearchAttributeValue{Key: key, Value: value})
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

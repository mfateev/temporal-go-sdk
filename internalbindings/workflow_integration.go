package internalbindings

import (
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/internal"
)

// IntegrationVersion versions the additional bindings maintained by this SDK
// fork. It does not promise stability for upstream internalbindings APIs.
const IntegrationVersion = 1

// GetLastFailure returns borrowed, read-only previous-run history metadata.
// Integrations must copy/serialize it before exposing it to another owner.
func GetLastFailure(env WorkflowEnvironment) *failurepb.Failure {
	return internal.GetLastFailureForIntegration(env)
}

// GetCurrentRunID returns the deterministic, reset-aware run identity. Read it
// before admitting workflow code on each task; it does not consume a sequence ID.
func GetCurrentRunID(env WorkflowEnvironment) string {
	return internal.GetCurrentRunIDForIntegration(env)
}

// GenerateChildWorkflowID reserves a child ID using the current reset-aware run
// seed and SDK sequence. Use that ID in ExecuteWorkflowParams.WorkflowID.
func GenerateChildWorkflowID(env WorkflowEnvironment) string {
	return internal.GenerateChildWorkflowIDForIntegration(env)
}

// UseMemoDataConverter selects memo serialization using recorded SDK flags.
// Call during the workflow task; it may record a flag on new histories.
func UseMemoDataConverter(env WorkflowEnvironment) bool {
	return internal.UseMemoDataConverterForIntegration(env)
}

// GetSearchAttributeUpdates returns a private copy including nil deletion
// markers. Keyword-list values are copied; keys are immutable SDK descriptors.
func GetSearchAttributeUpdates(attributes internal.SearchAttributes) map[internal.SearchAttributeKey]any {
	return internal.GetSearchAttributeUpdatesForIntegration(attributes)
}

// WorkerPluginRegistry is the registry supplied to worker startup plugins.
type WorkerPluginRegistry = internal.WorkerPluginRegistry

// WorkflowReplayPluginRegistry is the registry supplied to replay plugins.
type WorkflowReplayPluginRegistry = internal.WorkflowReplayPluginRegistry

// SetWorkerPluginRegistry overrides the registry supplied to all startup plugins,
// including plugins inherited from the client. Install it before Start or Run;
// it must not race with worker use. The registry must delegate to the underlying
// worker, not itself. Passing nil restores the default registry. Returns false
// for custom worker implementations, which are left unchanged.
func SetWorkerPluginRegistry(worker any, registry WorkerPluginRegistry) bool {
	return internal.SetWorkerPluginRegistryForIntegration(worker, registry)
}

// SetReplayerPluginRegistry overrides the registry supplied to all replay plugins.
// Install it before the first replay; it must not race with replayer use. The
// registry must delegate to the underlying replayer, not itself. Passing nil
// restores the default registry. Returns false for custom implementations.
func SetReplayerPluginRegistry(replayer any, registry WorkflowReplayPluginRegistry) bool {
	return internal.SetReplayerPluginRegistryForIntegration(replayer, registry)
}

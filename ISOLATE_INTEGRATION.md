# Additional SDK integration bindings

This branch includes official upstream main through v1.50.0. Ordinary Go SDK
workflows retain their existing APIs and execution path. External workflow
dispatchers can register a reset callback using the existing environment:

```go
env.RegisterResetHandler(func(info internalbindings.WorkflowResetInfo) {
    // Queue the copied identity for the next workflow task.
})
```

`WorkflowResetInfo` contains `NewRunID`, `BaseRunID` and `EventID`. Register before
`WorkflowDefinition.Execute` returns. A nil handler disables notifications.
The callback runs after the SDK updates its reset identity and random streams,
including when replay encounters each reset event. It may queue state changes;
workflow code must resume only from `OnWorkflowTaskStarted`.

Initialize deterministic identity from `WorkflowInfo.OriginalRunID`, then apply
reset callbacks in history order. The public `WorkflowExecution.RunID` identifies
the execution being processed even while replaying history before its reset.
Child IDs can use that tracked identity with `WorkflowEnvironment.GenerateSequence`.

The additional `internalbindings` helpers are:

- `GetLastFailure` reads previous-run failure metadata without exposing a private
  Go struct layout. Its borrowed protobuf is read-only and must be copied.
- `UseMemoDataConverter` preserves the recorded SDK memo encoding flag without
  exporting or duplicating its numeric value.
- `GetSearchAttributeUpdates` returns copied key/value pairs sorted by name and
  type, retaining unset markers and copying keyword lists. It uses an SDK-owned
  key index instead of interface-keyed map traversal.

`SetWorkerPluginRegistry` and `SetReplayerPluginRegistry` let a wrapper supply
the registry passed to startup/replay plugins, including plugins inherited from
clients. Install before worker use or the first replay; the wrapper delegates to
the underlying host instance. Nil restores the default registry.

`internalbindings.IntegrationVersion` is 2. Integrations validate this version.
Development uses a local SDK checkout synchronized with upstream main, carrying
these proposed integration changes. Upstream `internalbindings` still makes no
compatibility promise; these additions are supported by this fork only. They
are small enough to propose upstream independently of the isolate runtime.

These helpers do not change history commands, scheduling, codecs, or default
behavior. Call sequence/flag operations only while processing a workflow task.

The branch's `Isolate integration bindings` CI uses standard Go 1.26.7 for the
canonical quality checks, focused binding tests and reset/typed-attribute
integration tests with default and zero workflow cache. Custom-toolchain builds,
ownership checks and saved-history replay run in the SDK-owned
native Linux/macOS arm64/amd64 CI.

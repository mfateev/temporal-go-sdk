# Additional SDK integration bindings

This fork supplies the host side of the native isolate POC with a v1.50.0
SDK dependency. Ordinary SDK workflows retain their existing execution path.
The matching source revision is pinned by sdk-go-poc/toolchain/go-source.json. External workflow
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
these integration changes. Upstream `internalbindings` still makes no
compatibility promise; these additions are supported by this fork only. They
are independent of the Go runtime implementation.

These helpers do not change history commands, scheduling, codecs, or default
behavior. Call sequence/flag operations only while processing a workflow task.

The branch's `Isolate integration bindings` CI uses standard Go 1.26.7 for the
canonical quality checks, focused binding tests and reset/typed-attribute
integration tests with default and zero workflow cache. Custom-toolchain builds,
ownership checks and saved-history replay run in the SDK-owned
native Linux/macOS arm64/amd64 CI.

## Reimplementing the host additions

The host SDK remains responsible for event handling, retries, command state
machines, worker polling, codecs, plugins and its test environment. Implement the
following small binding surface without allowing the native dispatcher to inspect
private SDK struct layouts:

| Addition | Required invariant |
| --- | --- |
| Reset notifications | Invoke after host run identity/random state updates, in history order; a callback queues copied metadata and never resumes application code outside a task |
| Previous failure/result | Borrow read-only host protobuf metadata; require serialization/copy before another owner sees it |
| Memo conversion policy | Read the recorded SDK flag through the binding at the correct task point |
| Typed attributes | Maintain a name/type key index alongside values, copy keyword lists/deletion markers and return canonical updates without interface-key map iteration |
| Plugin registry overrides | Supply the native wrapper to inherited/explicit startup/replay plugins before concurrent use; delegate operations to the underlying instance |
| Effective worker configuration | Optional WorkerConfigurationProvider reports applied options without changing the Worker interface |
| ErrNoData | Immutable comparable sentinel retaining equality/errors.Is and ordinary default failure identity |

WorkflowDefinition creation and WorkflowEnvironment operations are host SDK
interfaces. The native SDK creates/starts its isolate, delivers history replies at
suspension boundaries and retires callback cells on definition close. These host
bindings must not grant raw owner control or share mutable protobuf objects with
private code. IntegrationVersion 2 checks these additions; source pins identify
the actual tested implementation.

The canonical build runner supports TEMPORAL_GO_COMMAND to choose a compiler for
SDK test binaries while running its analyzer/build tooling with ordinary Go.
See [CONTRIBUTING.md](CONTRIBUTING.md#selecting-the-go-command).

Native task phases, binary protocol and all public APIs are specified in the
[native SDK implementation guide](https://github.com/mfateev/sdk-go-poc/blob/task/modify-go-runtime-for-isolates/IMPLEMENTATION.md).
The [Go core guide](https://github.com/mfateev/golang-go/blob/task/modify-go-runtime-for-isolates/doc/isolates/IMPLEMENTATION.md)
specifies compiler state, ownership, dispatch and cleanup. Host SDK unit/integration
checks and native compiled/replay checks are separate gates.

package internal

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	ilog "go.temporal.io/sdk/internal/log"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func resetHistoryEvent(cause enumspb.WorkflowTaskFailedCause) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventId:   12,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskFailedEventAttributes{
			WorkflowTaskFailedEventAttributes: &historypb.WorkflowTaskFailedEventAttributes{
				Cause: cause, NewRunId: "new-run", BaseRunId: "base-run",
			},
		},
	}
}

func TestWorkflowResetHandlerHistoryOrder(t *testing.T) {
	for _, replay := range []bool{false, true} {
		t.Run(map[bool]string{false: "live", true: "replay"}[replay], func(t *testing.T) {
			env := &workflowEnvironmentImpl{
				workflowInfo:   &WorkflowInfo{currentRunID: "original-run"},
				commandsHelper: newCommandsHelper(),
				randoms:        make(map[string]*workflowRandomStream),
			}
			stream := env.GetRandomStream("held-stream")
			_ = stream.Uint64()
			var order []string
			env.RegisterResetHandler(func(info WorkflowResetInfo) {
				order = append(order, "reset")
				require.Equal(t, WorkflowResetInfo{NewRunID: "new-run", BaseRunID: "base-run", EventID: 12}, info)
				require.Equal(t, info.NewRunID, env.workflowInfo.currentRunID)
				require.Equal(t, replay, env.IsReplaying())
				expected := getRandomStream(make(map[string]*workflowRandomStream), info.NewRunID, "held-stream")
				require.Equal(t, expected.Uint64(), stream.Uint64(), "held SDK random streams must be reseeded before notification")
				info.NewRunID = "local-copy"
			})
			handler := &workflowExecutionEventHandlerImpl{workflowEnvironmentImpl: env, workflowDefinition: &mockWorkflowDefinition{OnWorkflowTaskStartedFunc: func(time.Duration) {
				order = append(order, "workflow-task")
				require.Equal(t, "new-run", env.workflowInfo.currentRunID)
			}}}
			require.NoError(t, handler.ProcessEvent(resetHistoryEvent(enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW), replay, false))
			require.Equal(t, []string{"reset"}, order)
			require.NoError(t, handler.ProcessEvent(&historypb.HistoryEvent{
				EventId: 14, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, EventTime: timestamppb.New(time.Unix(100, 0)),
				Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{}},
			}, replay, false))
			require.Equal(t, []string{"reset", "workflow-task"}, order)
		})
	}
}

func TestWorkflowResetHandlerOptionalAndNonReset(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "nil-handler", true: "registered"}[enabled], func(t *testing.T) {
			env := &workflowEnvironmentImpl{workflowInfo: &WorkflowInfo{currentRunID: "original-run"}, randoms: make(map[string]*workflowRandomStream)}
			stream := env.GetRandomStream("unchanged")
			expected := getRandomStream(make(map[string]*workflowRandomStream), "original-run", "unchanged")
			calls := 0
			env.RegisterResetHandler(func(WorkflowResetInfo) { calls++ })
			if !enabled {
				env.RegisterResetHandler(nil)
			}
			handler := &workflowExecutionEventHandlerImpl{workflowEnvironmentImpl: env}
			require.NoError(t, handler.ProcessEvent(resetHistoryEvent(enumspb.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND), true, false))
			require.Zero(t, calls)
			require.Equal(t, "original-run", env.workflowInfo.currentRunID)
			require.Equal(t, expected.Uint64(), stream.Uint64())
			require.NoError(t, handler.ProcessEvent(resetHistoryEvent(enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW), true, false))
			require.Equal(t, map[bool]int{false: 0, true: 1}[enabled], calls)
			require.Equal(t, "new-run", env.workflowInfo.currentRunID)
		})
	}
}

func TestWorkflowResetHandlerMultipleResets(t *testing.T) {
	env := &workflowEnvironmentImpl{workflowInfo: &WorkflowInfo{currentRunID: "original-run"}, randoms: make(map[string]*workflowRandomStream)}
	var seen []WorkflowResetInfo
	env.RegisterResetHandler(func(info WorkflowResetInfo) { seen = append(seen, info) })
	handler := &workflowExecutionEventHandlerImpl{workflowEnvironmentImpl: env}
	expected := []WorkflowResetInfo{{BaseRunID: "original-run", NewRunID: "first-reset", EventID: 12}, {BaseRunID: "first-reset", NewRunID: "second-reset", EventID: 24}}
	for _, info := range expected {
		event := resetHistoryEvent(enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW)
		event.EventId = info.EventID
		attributes := event.GetWorkflowTaskFailedEventAttributes()
		attributes.BaseRunId, attributes.NewRunId = info.BaseRunID, info.NewRunID
		require.NoError(t, handler.ProcessEvent(event, true, false))
	}
	require.Equal(t, expected, seen)
	require.Equal(t, "second-reset", env.workflowInfo.currentRunID)
}

// The adapter can reserve IDs before serialization using only reset notifications
// and the shared sequence, matching SDK-generated child command attributes.
func TestWorkflowResetChildIDParity(t *testing.T) {
	run := func(explicit bool) []string {
		env := &workflowEnvironmentImpl{
			workflowInfo:   &WorkflowInfo{currentRunID: "original-run"},
			commandsHelper: newCommandsHelper(),
			sdkFlags:       newSDKFlagSet(nil),
			dataConverter:  converter.GetDefaultDataConverter(),
			logger:         ilog.NewNopLogger(),
		}
		env.commandsHelper.setCurrentWorkflowTaskStartedEventID(3)
		identity := "original-run"
		env.RegisterResetHandler(func(info WorkflowResetInfo) { identity = info.NewRunID })
		handler := &workflowExecutionEventHandlerImpl{workflowEnvironmentImpl: env}
		var ids []string
		for i := 0; i < 2; i++ {
			options := WorkflowOptions{Namespace: "namespace", TaskQueueName: "queue"}
			if explicit {
				options.WorkflowID = identity + "_" + strconv.FormatInt(env.GenerateSequence(), 10)
			}
			env.ExecuteChildWorkflow(ExecuteWorkflowParams{WorkflowOptions: options, WorkflowType: &WorkflowType{Name: "child"}}, func(_ *commonpb.Payloads, err error) { require.NoError(t, err) }, func(_ WorkflowExecution, err error) { require.NoError(t, err) })
			commands := env.commandsHelper.getCommands(true)
			ids = append(ids, commands[len(commands)-1].GetStartChildWorkflowExecutionCommandAttributes().GetWorkflowId())
			if i == 0 {
				require.NoError(t, handler.ProcessEvent(resetHistoryEvent(enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW), true, false))
				env.commandsHelper.setCurrentWorkflowTaskStartedEventID(14)
			}
		}
		return ids
	}
	expected := run(false)
	require.Equal(t, []string{"original-run_5", "new-run_16"}, expected)
	require.Equal(t, expected, run(true))
}

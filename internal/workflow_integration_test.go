package internal

import (
	"testing"

	"github.com/stretchr/testify/require"
	failurepb "go.temporal.io/api/failure/v1"
)

type integrationEnvironment struct {
	WorkflowEnvironment
	info    WorkflowInfo
	useUser bool
	flags   []sdkFlag
}

func (e *integrationEnvironment) WorkflowInfo() *WorkflowInfo { return &e.info }
func (e *integrationEnvironment) TryUse(flag sdkFlag) bool {
	e.flags = append(e.flags, flag)
	return e.useUser
}

func TestWorkflowIntegrationHistoryMetadata(t *testing.T) {
	e := &integrationEnvironment{}
	require.Nil(t, GetLastFailureForIntegration(e))
	e.info.lastFailure = &failurepb.Failure{Message: "previous failure"}
	require.Same(t, e.info.lastFailure, GetLastFailureForIntegration(e))
	require.False(t, UseMemoDataConverterForIntegration(e))
	e.useUser = true
	require.True(t, UseMemoDataConverterForIntegration(e))
	require.Equal(t, []sdkFlag{SDKFlagMemoUserDCEncode, SDKFlagMemoUserDCEncode}, e.flags)
}

func TestWorkflowIntegrationSearchAttributeUpdates(t *testing.T) {
	list, removed := NewSearchAttributeKeyKeywordList("list"), NewSearchAttributeKeyInt64("removed")
	attributes := NewSearchAttributes(list.ValueSet([]string{"first"}), removed.ValueUnset())
	values := GetSearchAttributeUpdatesForIntegration(attributes)
	require.Len(t, values, 2)
	require.Equal(t, list, values[0].Key)
	require.Equal(t, removed, values[1].Key)
	require.Nil(t, values[1].Value)
	values[0].Value.([]string)[0] = "changed"
	values[1].Value = "changed"
	original := GetSearchAttributeUpdatesForIntegration(attributes)
	require.Equal(t, []string{"first"}, original[0].Value)
	require.Nil(t, original[1].Value)
}

func TestSearchAttributeCopiedCollectionUpdates(t *testing.T) {
	original := NewSearchAttributes()
	copy := original
	key := NewSearchAttributeKeyKeyword("same")
	key.ValueSet("value")(&copy)
	require.Equal(t, 1, original.Size())
	require.Equal(t, map[SearchAttributeKey]any{key: "value"}, original.GetUntypedValues())
	key.ValueUnset()(&original)
	require.Zero(t, copy.Size())
	key.ValueSet("again")(&copy)
	require.Len(t, GetSearchAttributeUpdatesForIntegration(original), 1)
}

func TestSearchAttributeCanonicalUpdateOrder(t *testing.T) {
	a := NewSearchAttributeKeyKeyword("a")
	number := NewSearchAttributeKeyInt64("a")
	z := NewSearchAttributeKeyString("z")
	attributes := NewSearchAttributes(z.ValueSet("last"), number.ValueSet(1), a.ValueSet("first"))
	values := GetSearchAttributeUpdatesForIntegration(attributes)
	require.Equal(t, []SearchAttributeKey{a, number, z}, []SearchAttributeKey{values[0].Key, values[1].Key, values[2].Key})
}

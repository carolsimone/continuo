package cmd

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAgentChatsCopyOfDescribeIsWhatTheCLIPrints keeps the copy of `continuo
// describe` that agent-chat's tests build the chat's tools from in step with
// this module, so those tests see every command the chat gets.
func TestAgentChatsCopyOfDescribeIsWhatTheCLIPrints(t *testing.T) {
	const agentChat = "../../../agent-chat"
	if _, err := os.Stat(agentChat); err != nil {
		t.Skipf("agent-chat's source not present (cli built alone): %v", err)
	}
	recorded, err := os.ReadFile(agentChat + "/adapters/cliexec/testdata/describe.json")
	require.NoError(t, err)

	var printed, errBuf bytes.Buffer
	require.Equal(t, 0, executeWith([]string{"describe"}, &printed, &errBuf), errBuf.String())

	var want, got any
	require.NoError(t, json.Unmarshal(printed.Bytes(), &want))
	require.NoError(t, json.Unmarshal(recorded, &got))
	if !reflect.DeepEqual(want, got) {
		t.Fatal("agent-chat/adapters/cliexec/testdata/describe.json is not what continuo describe prints; run make -C cli describe-copy")
	}
}

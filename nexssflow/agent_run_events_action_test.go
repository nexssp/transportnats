package nexssflow

import (
	"context"
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/nexssp/kernel/action"

	"github.com/nexssp/transportnats/tnats"
)

func TestFlowAgentRunEventActionPublishesCallerEnvelope(t *testing.T) {
	transport := tnats.New("", tnats.WithEmbeddedServer(tnats.EmbeddedConfig{
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	}))
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := transport.Do(ctx, nil)
		done <- err
	}()
	readyCtx, cancelReady := context.WithTimeout(t.Context(), 5*time.Second)
	if err := transport.WaitReady(readyCtx); err != nil {
		cancelReady()
		stop()
		waitForNATSFlowTransport(t, done)
		t.Fatalf("start embedded JetStream transport: %v", err)
	}
	cancelReady()
	defer func() {
		stop()
		waitForNATSFlowTransport(t, done)
	}()

	library := Library(transport, Config{Timeout: 3 * time.Second})
	act := actionByName(t, library.Actions, "nats.publish_agent_run_event")
	input := map[string]any{
		"version":      tnats.AgentRunEventVersion,
		"message_id":   "message-42",
		"run_id":       "run-7",
		"agent_id":     "agent-3",
		"workspace_id": "opaque-workspace-2",
		"kind":         "run.started",
		"sequence":     42,
		"payload":      map[string]any{"state": "started", "elapsed_ms": 5},
	}
	invalidInput := maps.Clone(input)
	invalidInput["message_id"] = ""
	if _, err := action.InvokeAny(t.Context(), act, invalidInput); err == nil {
		t.Fatal("Agent run event action accepted an envelope without message_id")
	}
	callCtx, cancelCall := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelCall()
	result, err := action.InvokeAny(callCtx, act, input)
	if err != nil {
		t.Fatalf("invoke Agent run event action: %v", err)
	}
	response, ok := result.(map[string]any)
	if !ok || response["status"] != "published" || response["message_id"] != "message-42" {
		t.Fatalf("action result = %#v, want published message-42 response", result)
	}

	message, err := transport.JetStream().GetMsg(tnats.AgentRunEventsStream, 1)
	if err != nil {
		t.Fatalf("read published Agent run event: %v", err)
	}
	var event tnats.AgentRunEvent
	if err := json.Unmarshal(message.Data, &event); err != nil {
		t.Fatalf("decode published Agent run event: %v", err)
	}
	if event.Version != tnats.AgentRunEventVersion || event.MessageID != "message-42" ||
		event.RunID != "run-7" || event.AgentID != "agent-3" ||
		event.WorkspaceID != "opaque-workspace-2" || event.Kind != "run.started" || event.Sequence != 42 {
		t.Fatalf("published event envelope = %+v, want caller-supplied fields unchanged", event)
	}
	var payload map[string]any
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		t.Fatalf("decode published event payload: %v", err)
	}
	if payload["state"] != "started" || payload["elapsed_ms"] != float64(5) {
		t.Fatalf("published payload = %#v, want supplied metadata object", payload)
	}
}

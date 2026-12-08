package tnats_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/nexssp/transportnats/tnats"
)

func TestAgentRunEventValidate(t *testing.T) {
	valid := tnats.AgentRunEvent{
		Version:     tnats.AgentRunEventVersion,
		MessageID:   "msg-1",
		RunID:       "run-1",
		AgentID:     "agent-1",
		WorkspaceID: "opaque-workspace-1",
		Kind:        "run.started",
		Sequence:    1,
		Payload:     json.RawMessage(`{"state":"started"}`),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("Validate(valid event) = %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*tnats.AgentRunEvent)
	}{
		{name: "unsupported version", mutate: func(event *tnats.AgentRunEvent) { event.Version++ }},
		{name: "missing message ID", mutate: func(event *tnats.AgentRunEvent) { event.MessageID = "" }},
		{name: "missing run ID", mutate: func(event *tnats.AgentRunEvent) { event.RunID = "" }},
		{name: "missing agent ID", mutate: func(event *tnats.AgentRunEvent) { event.AgentID = "" }},
		{name: "missing workspace ID", mutate: func(event *tnats.AgentRunEvent) { event.WorkspaceID = "" }},
		{name: "missing kind", mutate: func(event *tnats.AgentRunEvent) { event.Kind = "" }},
		{name: "missing payload", mutate: func(event *tnats.AgentRunEvent) { event.Payload = nil }},
		{name: "invalid payload JSON", mutate: func(event *tnats.AgentRunEvent) { event.Payload = json.RawMessage(`{"state":`) }},
		{name: "non-object payload", mutate: func(event *tnats.AgentRunEvent) { event.Payload = json.RawMessage(`[]`) }},
		{name: "null payload", mutate: func(event *tnats.AgentRunEvent) { event.Payload = json.RawMessage(`null`) }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			event := valid
			test.mutate(&event)
			if err := event.Validate(); err == nil {
				t.Fatal("Validate() = nil, want validation error")
			}
		})
	}
}

func TestPublishAgentRunEvent(t *testing.T) {
	_, natsURL := runEmbeddedNATS(t)
	ctx := t.Context()
	event := tnats.AgentRunEvent{
		Version:     tnats.AgentRunEventVersion,
		MessageID:   "event-2026-12-08-001",
		RunID:       "run-42",
		AgentID:     "agent-7",
		WorkspaceID: "opaque:workspace/id",
		Kind:        "run.started",
		Sequence:    1,
		Payload:     json.RawMessage(`{"state":"started","attempt":1}`),
	}

	publisher := tnats.New(natsURL)
	defer publisher.Close()
	if err := publisher.PublishAgentRunEvent(ctx, event); err != nil {
		t.Fatalf("PublishAgentRunEvent() error = %v", err)
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect observer: %v", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream(): %v", err)
	}

	stream, err := js.StreamInfo(tnats.AgentRunEventsStream)
	if err != nil {
		t.Fatalf("StreamInfo(%q): %v", tnats.AgentRunEventsStream, err)
	}
	if stream.Config.MaxAge != 7*24*time.Hour {
		t.Fatalf("stream MaxAge = %s, want 7 days", stream.Config.MaxAge)
	}
	if stream.Config.Storage != nats.FileStorage || stream.Config.Retention != nats.LimitsPolicy || stream.Config.Discard != nats.DiscardOld {
		t.Fatalf("stream policy = storage %v, retention %v, discard %v; want file/limits/discard-old", stream.Config.Storage, stream.Config.Retention, stream.Config.Discard)
	}
	if !reflect.DeepEqual(stream.Config.Subjects, []string{tnats.AgentRunEventsSubject}) {
		t.Fatalf("stream subjects = %#v, want [%q]", stream.Config.Subjects, tnats.AgentRunEventsSubject)
	}

	sub, err := js.PullSubscribe(
		tnats.AgentRunEventsSubject,
		"agent-run-events-test",
		nats.BindStream(tnats.AgentRunEventsStream),
	)
	if err != nil {
		t.Fatalf("PullSubscribe(): %v", err)
	}
	defer sub.Unsubscribe()

	messages, err := sub.Fetch(1, nats.MaxWait(3*time.Second))
	if err != nil {
		t.Fatalf("Fetch(first delivery): %v", err)
	}
	assertRunEventMessage(t, messages[0], event, 1)

	if err := messages[0].Nak(); err != nil {
		t.Fatalf("Nak(): %v", err)
	}
	redelivered, err := sub.Fetch(1, nats.MaxWait(3*time.Second))
	if err != nil {
		t.Fatalf("Fetch(redelivery): %v", err)
	}
	assertRunEventMessage(t, redelivered[0], event, 2)
	if err := redelivered[0].Ack(); err != nil {
		t.Fatalf("Ack(redelivery): %v", err)
	}
}

func TestPublishAgentRunEventRejectsIncompatibleStream(t *testing.T) {
	_, natsURL := runEmbeddedNATS(t)
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream(): %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:      tnats.AgentRunEventsStream,
		Subjects:  []string{tnats.AgentRunEventsSubject},
		Storage:   nats.FileStorage,
		Retention: nats.LimitsPolicy,
		Discard:   nats.DiscardOld,
		MaxAge:    time.Hour,
	}); err != nil {
		t.Fatalf("AddStream(incompatible config): %v", err)
	}

	event := tnats.AgentRunEvent{
		Version:     tnats.AgentRunEventVersion,
		MessageID:   "event-1",
		RunID:       "run-1",
		AgentID:     "agent-1",
		WorkspaceID: "workspace-1",
		Kind:        "run.started",
		Payload:     json.RawMessage(`{"state":"started"}`),
	}
	publisher := tnats.New(natsURL)
	defer publisher.Close()
	if err := publisher.PublishAgentRunEvent(t.Context(), event); err == nil {
		t.Fatal("PublishAgentRunEvent() = nil, want incompatible stream error")
	}
	info, err := js.StreamInfo(tnats.AgentRunEventsStream)
	if err != nil {
		t.Fatalf("StreamInfo(): %v", err)
	}
	if info.Config.MaxAge != time.Hour {
		t.Fatalf("incompatible stream MaxAge changed to %s, want %s", info.Config.MaxAge, time.Hour)
	}
}

func assertRunEventMessage(t *testing.T, message *nats.Msg, want tnats.AgentRunEvent, wantDeliveries uint64) {
	t.Helper()

	if message.Subject != tnats.AgentRunEventsSubject {
		t.Fatalf("message subject = %q, want %q", message.Subject, tnats.AgentRunEventsSubject)
	}
	if got := message.Header.Get(nats.MsgIdHdr); got != want.MessageID {
		t.Fatalf("NATS message ID = %q, want %q", got, want.MessageID)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(message.Data, &fields); err != nil {
		t.Fatalf("unmarshal event fields: %v", err)
	}
	wantFields := []string{"version", "message_id", "run_id", "agent_id", "workspace_id", "kind", "sequence", "payload"}
	if len(fields) != len(wantFields) {
		t.Fatalf("event has %d fields, want exactly %d: %s", len(fields), len(wantFields), message.Data)
	}
	for _, field := range wantFields {
		if _, ok := fields[field]; !ok {
			t.Errorf("event field %q is missing", field)
		}
	}
	var got tnats.AgentRunEvent
	if err := json.Unmarshal(message.Data, &got); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	if got.Version != want.Version || got.MessageID != want.MessageID || got.RunID != want.RunID ||
		got.AgentID != want.AgentID || got.WorkspaceID != want.WorkspaceID || got.Kind != want.Kind ||
		got.Sequence != want.Sequence || !reflect.DeepEqual(got.Payload, want.Payload) {
		t.Fatalf("event = %+v, want %+v", got, want)
	}
	metadata, err := message.Metadata()
	if err != nil {
		t.Fatalf("Metadata(): %v", err)
	}
	if metadata.NumDelivered != wantDeliveries {
		t.Fatalf("delivery count = %d, want %d", metadata.NumDelivered, wantDeliveries)
	}
}

package tnats

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nexssp/kernel/xerr"
)

const (
	// AgentRunEventsStream is the shared JetStream stream for Agent run events.
	AgentRunEventsStream = "AGENTS_RUN_EVENTS"
	// AgentRunEventsSubject is the versioned subject for Agent run events.
	AgentRunEventsSubject = "agents.run.events.v1"
	// AgentRunEventVersion is the JSON envelope version used on AgentRunEventsSubject.
	AgentRunEventVersion = 1
)

const agentRunEventsMaxAge = 7 * 24 * time.Hour

// AgentRunEvent is the versioned metadata envelope published to JetStream.
// Payload must be a JSON object containing metadata only; callers must not put
// raw command output or host paths in it. Validation checks JSON object shape,
// but cannot classify arbitrary payload values or derive event provenance.
// Callers must supply the IDs and monotonically increasing sequence.
type AgentRunEvent struct {
	Version     int             `json:"version"`
	MessageID   string          `json:"message_id"`
	RunID       string          `json:"run_id"`
	AgentID     string          `json:"agent_id"`
	WorkspaceID string          `json:"workspace_id"`
	Kind        string          `json:"kind"`
	Sequence    uint64          `json:"sequence"`
	Payload     json.RawMessage `json:"payload"`
}

// Validate checks the structural requirements of an Agent run event.
// Sequence ordering and payload content policy remain the caller's responsibility.
func (event AgentRunEvent) Validate() error {
	if event.Version != AgentRunEventVersion {
		return xerr.BadRequest("agent run event version must be 1")
	}
	required := [...]struct {
		name  string
		value string
	}{
		{name: "message_id", value: event.MessageID},
		{name: "run_id", value: event.RunID},
		{name: "agent_id", value: event.AgentID},
		{name: "workspace_id", value: event.WorkspaceID},
		{name: "kind", value: event.Kind},
	}
	for _, field := range required {
		if field.value == "" {
			return xerr.BadRequest("agent run event " + field.name + " is required")
		}
	}

	var payload map[string]json.RawMessage
	if len(event.Payload) == 0 || json.Unmarshal(event.Payload, &payload) != nil || payload == nil {
		return xerr.BadRequest("agent run event payload must be a JSON object")
	}
	return nil
}

// PublishAgentRunEvent writes an explicitly identified event to the shared
// seven-day JetStream stream. The caller supplies all provenance and sequence
// fields; message_id is also used as JetStream's bounded deduplication key.
func (t *Transport) PublishAgentRunEvent(ctx context.Context, event AgentRunEvent) error {
	if err := event.Validate(); err != nil {
		return err
	}
	if _, err := t.EnsureConn(ctx); err != nil {
		return err
	}

	js, err := t.ensureJetStream()
	if err != nil {
		return err
	}

	cacheKey := AgentRunEventsStream + ":" + AgentRunEventsSubject
	if _, ok := t.verifiedStreams.Load(cacheKey); !ok {
		if streamErr := t.ensureAgentRunEventsStream(js); streamErr != nil {
			return streamErr
		}
		t.verifiedStreams.Store(cacheKey, struct{}{})
	}

	body, err := json.Marshal(event)
	if err != nil {
		return xerr.Internal("nats: marshal agent run event", err)
	}

	msg := nats.NewMsg(AgentRunEventsSubject)
	msg.Data = body
	msg.Header.Set(nats.MsgIdHdr, event.MessageID)
	injectContextHeaders(ctx, msg)

	if _, err := js.PublishMsg(msg, nats.Context(ctx)); err != nil {
		return MapError(err)
	}
	return nil
}

func (t *Transport) ensureAgentRunEventsStream(js nats.JetStreamContext) error {
	t.streamConfigMu.Lock()
	defer t.streamConfigMu.Unlock()

	for range 3 {
		info, err := js.StreamInfo(AgentRunEventsStream)
		if errors.Is(err, nats.ErrStreamNotFound) {
			config := &nats.StreamConfig{
				Name:      AgentRunEventsStream,
				Subjects:  []string{AgentRunEventsSubject},
				Storage:   nats.FileStorage,
				Retention: nats.LimitsPolicy,
				Discard:   nats.DiscardOld,
				MaxAge:    agentRunEventsMaxAge,
			}
			_, addErr := js.AddStream(config)
			if addErr == nil {
				return nil
			}
			if errors.Is(addErr, nats.ErrStreamNameAlreadyInUse) {
				continue
			}
			return MapError(addErr)
		}
		if err != nil {
			return MapError(err)
		}
		if !validAgentRunEventsStream(info.Config) {
			return xerr.Conflict("nats: existing AGENTS_RUN_EVENTS stream does not match the Agent run event contract")
		}
		return nil
	}

	return xerr.Conflict("nats: AGENTS_RUN_EVENTS stream changed repeatedly during provisioning")
}

func validAgentRunEventsStream(config nats.StreamConfig) bool {
	return len(config.Subjects) == 1 &&
		config.Subjects[0] == AgentRunEventsSubject &&
		config.Storage == nats.FileStorage &&
		config.Retention == nats.LimitsPolicy &&
		config.Discard == nats.DiscardOld &&
		config.MaxAge == agentRunEventsMaxAge
}

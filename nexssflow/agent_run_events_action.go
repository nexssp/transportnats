package nexssflow

import (
	"context"

	"github.com/nexssp/kernel/action"

	"github.com/nexssp/transportnats/tnats"
)

func agentRunEventAction(tr *tnats.Transport, cfg Config) action.AnyAction {
	return action.New("nats.publish_agent_run_event", func(ctx context.Context, event tnats.AgentRunEvent) (map[string]any, error) {
		callCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		defer cancel()

		if err := tr.PublishAgentRunEvent(callCtx, event); err != nil {
			return nil, err
		}
		return map[string]any{
			"status":     "published",
			"stream":     tnats.AgentRunEventsStream,
			"subject":    tnats.AgentRunEventsSubject,
			"message_id": event.MessageID,
		}, nil
	}).Description("Publish an Agent run event; callers supply provenance, sequence, and sanitized metadata only").Tag("transport", "nats", "agent", "events").Build()
}

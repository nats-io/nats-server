// Package dispatch demonstrates bounded, at-least-once agent task delivery
// over JetStream. It deliberately does not execute tools or call an LLM.
package dispatch

import (
	"context"
	"errors"
	"regexp"

	"github.com/nats-io/nats.go"
)

const MaxPayload = 64 * 1024

var token = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Publish submits an immutable logical task. Reuse the same tenant/taskID and
// payload for a retry; JetStream deduplication is bounded by the stream window.
// Task IDs are not authorization, nor is deduplication a durable result ledger.
func Publish(ctx context.Context, js nats.JetStreamContext, tenant, taskID string, payload []byte) (*nats.PubAck, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !token.MatchString(tenant) || !token.MatchString(taskID) {
		return nil, errors.New("invalid tenant or task ID")
	}
	if len(payload) == 0 || len(payload) > MaxPayload {
		return nil, errors.New("invalid task payload size")
	}
	msg := nats.NewMsg("agent.tasks." + tenant)
	msg.Header.Set(nats.MsgIdHdr, tenant + ":" + taskID)
	msg.Data = payload
	return js.PublishMsg(msg, nats.Context(ctx))
}

// ConsumeOne fetches one task and confirms the acknowledgment only after the
// handler reports success. The handler must durably deduplicate external
// effects; failure or ambiguous acknowledgment may lead to redelivery.
func ConsumeOne(ctx context.Context, sub *nats.Subscription, handler func(context.Context, *nats.Msg) error) error {
	if handler == nil {
		return errors.New("missing task handler")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	msgs, err := sub.Fetch(1, nats.Context(ctx))
	if err != nil {
		return err
	}
	if len(msgs) != 1 {
		return errors.New("expected exactly one task")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(msgs[0].Data) == 0 || len(msgs[0].Data) > MaxPayload {
		return errors.New("invalid task payload size")
	}
	if err := handler(ctx, msgs[0]); err != nil {
		return err
	}
	return msgs[0].AckSync(nats.Context(ctx))
}

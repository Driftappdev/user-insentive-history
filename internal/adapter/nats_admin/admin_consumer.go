package natsadmin

import (
	"context"
	"encoding/json"
	"log"

	"github.com/nats-io/nats.go"
)

type Command struct {
	Action         string         `json:"action"`
	Payload        map[string]any `json:"payload"`
	IdempotencyKey string         `json:"idempotency_key"`
}

type Handler func(context.Context, Command) error

func Subscribe(ctx context.Context, nc *nats.Conn, subject string, h Handler) error {
	_, err := nc.Subscribe(subject, func(msg *nats.Msg) {
		var cmd Command
		if err := json.Unmarshal(msg.Data, &cmd); err != nil {
			log.Printf("admin_nats_invalid_payload: %v", err)
			return
		}
		if cmd.Action == "" {
			log.Printf("admin_nats_missing_action")
			return
		}
		if err := h(ctx, cmd); err != nil {
			log.Printf("admin_nats_command_failed action=%s err=%v", cmd.Action, err)
		}
	})
	return err
}


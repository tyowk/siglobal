package gateway

import (
	"context"
	"database/sql"
	"errors"

	apierrors "github.com/tyowk/siglobal/internal/errors"
	"github.com/tyowk/siglobal/internal/message"
)

type messageOwnership struct{ o *Ownership }

// Validate translates this package's ownership errors into the message
// package's.
func (m messageOwnership) Validate(ctx context.Context, gatewayID, channelID string, generation int64) error {
	return translateMessageOwnershipError(m.o.Validate(ctx, gatewayID, channelID, generation))
}

func (m messageOwnership) ValidateTx(ctx context.Context, tx *sql.Tx, gatewayID, channelID string, generation int64) error {
	return translateMessageOwnershipError(m.o.ValidateTx(ctx, tx, gatewayID, channelID, generation))
}

func translateMessageOwnershipError(err error) error {
	switch {
	case errors.Is(err, ErrNotOwner):
		return message.ErrNotOwner
	case errors.Is(err, ErrOwnershipExpired):
		return message.ErrOwnershipExpired
	}
	return err
}

// MessageOwnership adapts the ownership manager for message.NewProcessor.
func MessageOwnership(o *Ownership) message.OwnershipChecker { return messageOwnership{o} }

type messageAck struct {
	Accepted        bool   `json:"accepted"`
	GlobalMessageID string `json:"global_message_id"`
	Status          string `json:"status"`
	Duplicate       bool   `json:"duplicate"`
}

// EnableMessageOps registers create, edit and delete. Message changes are
// acknowledged only after their durable state and delivery jobs are committed.
func (h *Hub) EnableMessageOps(proc *message.Processor) {
	h.Register(OpMessageCreate, func(ctx context.Context, s *Session, p Packet) error {
		var ev message.CreateEvent
		if err := decodeLenient(p.Data, &ev); err != nil {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "message_create payload is invalid"}
		}
		if !s.ownsShard(shardForGuild(ev.Message.GuildID, s.ShardCount)) {
			return &HandlerError{Code: apierrors.Forbidden, Message: "this process does not own the message guild's shard"}
		}
		res, err := proc.Create(ctx, s.GatewayID, ev)
		if err != nil {
			if rj, ok := errors.AsType[*message.Rejection](err); ok {
				return &HandlerError{Code: rj.Code, Message: rj.Message}
			}
			return err
		}
		s.send(OpMessageAck, p.ID, messageAck{
			Accepted: true, GlobalMessageID: res.GlobalMessageID, Status: res.Status, Duplicate: res.Duplicate,
		}, false)
		return nil
	})
	h.Register(OpMessageEdit, func(ctx context.Context, s *Session, p Packet) error {
		var ev message.EditEvent
		if err := decodeLenient(p.Data, &ev); err != nil {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "message_edit payload is invalid"}
		}
		if !s.ownsShard(shardForGuild(ev.GuildID, s.ShardCount)) {
			return &HandlerError{Code: apierrors.Forbidden, Message: "this process does not own the message guild's shard"}
		}
		res, err := proc.EditSource(ctx, s.GatewayID, ev, p.ID)
		if err != nil {
			return messageOperationError(err)
		}
		s.send(OpMessageAck, p.ID, messageAck{
			Accepted: true, GlobalMessageID: res.GlobalMessageID, Status: res.Status,
		}, false)
		return nil
	})
	h.Register(OpMessageDelete, func(ctx context.Context, s *Session, p Packet) error {
		var ev message.DeleteEvent
		if err := decodeLenient(p.Data, &ev); err != nil {
			return &HandlerError{Code: apierrors.InvalidRequest, Message: "message_delete payload is invalid"}
		}
		if !s.ownsShard(shardForGuild(ev.GuildID, s.ShardCount)) {
			return &HandlerError{Code: apierrors.Forbidden, Message: "this process does not own the message guild's shard"}
		}
		res, err := proc.DeleteSource(ctx, s.GatewayID, ev, p.ID)
		if err != nil {
			return messageOperationError(err)
		}
		s.send(OpMessageAck, p.ID, messageAck{
			Accepted: true, GlobalMessageID: res.GlobalMessageID, Status: res.Status,
		}, false)
		return nil
	})
}

func messageOperationError(err error) error {
	if rejection, ok := errors.AsType[*message.Rejection](err); ok {
		return &HandlerError{Code: rejection.Code, Message: rejection.Message}
	}
	return err
}

package actors

import (
	"context"
	"sync/atomic"
	"uuid"
)

type ReplyTo struct {
	ctx         context.Context
	responded   atomic.Bool

	// Sync: Outer -> Actor
	replyChan   chan ActorMessage 
	
	//Async: Actor -> Actor
	ActorEngine *ActorEngine
	To          AID
	RequestID   uuid.UUID
}

/*
Sync

Outer -> Actor

Создает временный chan ActorMessage, 1
*/
func outerReplyTo(
	RequestCtx context.Context,
) *ReplyTo {
	return &ReplyTo{
		ctx: RequestCtx,
		replyChan: make(chan ActorMessage, 1),
	}
}

/*
Async

Actor -> Actor 

Отправляет напрямую в Mailbox
*/
func actorReplyTo(
	RequestCtx context.Context,
	Engine *ActorEngine,
	To AID,
	RequestID uuid.UUID,
) *ReplyTo {
	return &ReplyTo{
		ctx: RequestCtx,
		ActorEngine: Engine,
		To: To,
		RequestID: RequestID,
	}
}

func (ReplyTo *ReplyTo) reply(
	From AID,
	Msg ActorMessage,
) error {
	if ReplyTo.ctx == nil {
		return INVALID_REQUESTCTX
	}

	if ReplyTo.responded.Load() {
		return ALREADY_RESPONDED
	}

	if err := ReplyTo.ctx.Err(); err != nil {
		return err
	}

	if !ReplyTo.responded.CompareAndSwap(false, true) {
		return ALREADY_RESPONDED
	}

	if ReplyTo.replyChan != nil {
		ReplyTo.replyChan <- Msg
		return nil
	}

	err := 	ReplyTo.ActorEngine.respond(
		ReplyTo.ctx,
		From,
		ReplyTo.To,
		Msg,
		ReplyTo.RequestID,
	)
	if err != nil {
		ReplyTo.responded.Store(false)
		return err
	}

	return nil
}
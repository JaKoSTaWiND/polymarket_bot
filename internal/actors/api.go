package actors

import (
	"context"
	"errors"
	"time"
	"uuid"
)

var (
	REQUESTCTX_ERR = errors.New("Ошибка RequestCtx")
)

type ActorAPI struct {
	Self        AID
	Sender      AID
	ActorEngine *ActorEngine
	ActorCell   *ActorCell
	Ctx         context.Context // Отменяется при Stop(..., false) или после выхода из Run.
	RequestID   uuid.UUID
	RequestCtx  context.Context // Контекст для управления Request
}

/*
Отправляет сообщение Актору, передает в ActorEngine свой AID

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorAPI *ActorAPI) Send(
	ctx context.Context,
	To AID,
	Msg ActorMessage,
) error {
	return ActorAPI.ActorEngine.Send(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
	)
}

/*
Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorAPI *ActorAPI) Request(
	ctx context.Context,
	To AID,
	Msg ActorMessage,
	Timeout time.Duration,
) (uuid.UUID, error) {

	if err := ctx.Err(); err != nil {
		return uuid.Nil(), err
	}

	RequestID := uuid.NewV7()

	RequestCtx := ActorAPI.ActorCell.RegisterPendingRequest( // Запись в ActorCell.PendingRequests
		ctx,
		To,
		Msg,
		Timeout,
		RequestID,
	)

	// отправить ActorEngine.Request()
	err := ActorAPI.ActorEngine.Request(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
		RequestID,
		RequestCtx,
	)
	if err != nil { // ActorEngine не смог отправить Mail другому Актору
		ActorAPI.ActorCell.UnregisterPendingRequest(RequestID) // Удаление из PendingRequests
		return uuid.Nil(), err
	}

	ActorAPI.ActorCell.WatchRequestTimeout(RequestCtx, RequestID)

	return RequestID, nil
}

/*
Errors:
  - [REQUESTCTX_ERR]
  - [AID_NOT_FOUND]
*/
func (ActorAPI *ActorAPI) Respond(
	Msg ActorMessage,
) error {
	if ActorAPI.RequestCtx == nil {
		return REQUESTCTX_ERR
	}

	err := ActorAPI.RequestCtx.Err()
	if err != nil {
		return err
	}

	return ActorAPI.ActorEngine.Respond(
		ActorAPI.RequestCtx,
		ActorAPI.Self,
		ActorAPI.Sender,
		Msg,
		ActorAPI.RequestID,
	)
}

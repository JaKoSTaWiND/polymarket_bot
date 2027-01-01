package actors

import (
	"context"
	"time"
	"uuid"
)

type ActorAPI struct {
	Self        AID
	Sender      AID
	ActorEngine *ActorEngine
	ActorCell   *ActorCell
	Ctx         context.Context // Отменяется при Stop(..., false) или после выхода из Run.
	RequestID   uuid.UUID
	RequestCtx  context.Context // Контекст для управления Request
	replyTo     *ReplyTo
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
	return ActorAPI.ActorEngine.send(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
	)
}

/*
Подготавливает Request:
  - проверяет ошибку ctx
  - генерирует RequestID
  - записывает Request в ActorCell.PendingRequests
  - создаёт replyTo для доставки ответа в Mailbox отправителя
*/
func (ActorAPI *ActorAPI) createRequest(
	ctx context.Context,
	Timeout time.Duration,
) (
	context.Context, // RequestCtx
	uuid.UUID, // RequestID
	*ReplyTo,
	error,
) {
	if err := ctx.Err(); err != nil {
		return ctx, uuid.Nil(), nil, err
	}

	RequestID := uuid.NewV7()

	if Timeout <= 0 {
		Timeout = ActorAPI.ActorEngine.getRequestTimeout()
	}

	RequestCtx, err := ActorAPI.ActorCell.RegisterPendingRequest( // Запись в ActorCell.PendingRequests
		ctx,
		Timeout,
		RequestID,
	)
	if err != nil {
		return nil, uuid.Nil(), nil, err
	}

	ReplyTo := actorReplyTo(
		RequestCtx,
		ActorAPI.ActorEngine,
		ActorAPI.Self,
		RequestID,
	)

	return RequestCtx, RequestID, ReplyTo, nil

}

/*
Завершает отправку Request:
  - если err, то удаляет запись Request из ActorCell.PendingRequests
  - создает обработчик на Timeout Request
*/
func (ActorAPI *ActorAPI) finishRequestSend(
	RequestCtx context.Context,
	RequestID uuid.UUID,
	err error,
) (uuid.UUID, error) {
	if err != nil {
		ActorAPI.ActorCell.UnregisterPendingRequest(RequestID)
		return uuid.Nil(), err
	}

	ActorAPI.ActorCell.WatchRequestTimeout(RequestCtx, RequestID)

	return RequestID, nil
}

/*
Отправлеяет Request конкретному актору по его AID

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorAPI *ActorAPI) RequestByAID(
	ctx context.Context,
	To AID,
	Msg ActorMessage,
	Timeout time.Duration,
) (uuid.UUID, error) {

	RequestCtx, RequestID, ReplyTo, err := ActorAPI.createRequest(
		ctx,
		Timeout,
	)
	if err != nil {
		return uuid.Nil(), err
	}

	// отправить ActorEngine.Request()
	err = ActorAPI.ActorEngine.requestByAID(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
		RequestID,
		RequestCtx,
		ReplyTo,
	)

	return ActorAPI.finishRequestSend(
		RequestCtx,
		RequestID,
		err,
	)
}

/*
Отправляет Request Актору исходя из RouterMethod по выбранному Kind

Errors:
  - [GROUP_NOT_FOUND]
*/
func (ActorAPI *ActorAPI) RequestByKind(
	ctx context.Context,
	Kind Kind,
	Msg ActorMessage,
	Timeout time.Duration,
) (uuid.UUID, error) {

	RequestCtx, RequestID, ReplyTo, err := ActorAPI.createRequest(
		ctx,
		Timeout,
	)
	if err != nil {
		return uuid.Nil(), err
	}

	err = ActorAPI.ActorEngine.requestByKind(
		ctx,
		ActorAPI.Self,
		Kind,
		Msg,
		RequestID,
		RequestCtx,
		ReplyTo,
	)

	return ActorAPI.finishRequestSend(RequestCtx, RequestID, err)
}

/*
Errors:
  - [INVALID_REQUESTCTX]
  - [ALREADY_RESPONDED]
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
  - context.Canceled / context.DeadlineExceeded
*/
func (ActorAPI *ActorAPI) Respond(
	Msg ActorMessage,
) error {
	if ActorAPI.replyTo == nil {
		return INVALID_REQUESTCTX
	}

	return ActorAPI.replyTo.reply(ActorAPI.Self, Msg)
}

// Создаёт дочернего актора
func (ActorAPI *ActorAPI) SpawnChild(
	ctx context.Context,
	Kind Kind,
	ID ID,
	ActorFactory ActorFactory,
) error {
	return ActorAPI.ActorEngine.spawn(
		ctx,
		ActorAPI.ActorCell,
		Kind,
		ID,
		ActorFactory,
	)
}

func (ActorAPI *ActorAPI) StopChildren(
	ctx context.Context,
	Graceful bool,
) {
	ActorAPI.ActorEngine.StopChildren(ctx, ActorAPI.ActorCell, Graceful)
}

// Возвращает AID родителя
func (ActorAPI *ActorAPI) Parent() (AID, bool) {
	ParentAID := ActorAPI.ActorCell.ParentAID

	return ParentAID, ParentAID != ""
}

// IsChild возвращает AID ребёнка с указанными Kind и ID или пустой AID и false.
func (ActorAPI *ActorAPI) IsChild(
	Kind Kind,
	ID ID,
) (AID, bool) {
	ChildAID := SetAID(Kind, ID)
	if !ActorAPI.ActorEngine.ActorRegistry.IsChildAIDByParentCell(ActorAPI.ActorCell, ChildAID) {
		return "", false
	}

	return ChildAID, true
}

// Children возвращает копию списка AID непосредственных детей актора.
func (ActorAPI *ActorAPI) Children() []AID {
	return ActorAPI.ActorEngine.ActorRegistry.GetChildrenAIDSByParentCell(ActorAPI.ActorCell)
}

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
Подготавливает Request:
	- проверяет ошибку ctx
	- генерирует RequestID
	- записывает Request в ActorCell.PendingRequests
*/
func (ActorAPI *ActorAPI) createRequest(
	ctx context.Context,
	Msg ActorMessage,
	Timeout time.Duration,
) (
	context.Context, // RequestCtx
	uuid.UUID, // RequestID
	error,
) {
	if err := ctx.Err(); err != nil {
		return ctx, uuid.Nil(), err
	}

	RequestID := uuid.NewV7()

	RequestCtx := ActorAPI.ActorCell.RegisterPendingRequest( // Запись в ActorCell.PendingRequests
		ctx,
		Msg,
		Timeout,
		RequestID,
	)

	return RequestCtx, RequestID, nil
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

	RequestCtx, RequestID, err := ActorAPI.createRequest(
		ctx,
		Msg,
		Timeout,
	)
	if err != nil {
		return uuid.Nil(), err
	}

	// отправить ActorEngine.Request()
	err = ActorAPI.ActorEngine.RequestByAID(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
		RequestID,
		RequestCtx,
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

	RequestCtx, RequestID, err := ActorAPI.createRequest(
		ctx,
		Msg,
		Timeout,
	)
	if err != nil {
		return uuid.Nil(), err
	}

	err = ActorAPI.ActorEngine.RequestByKind(
		ctx,
		ActorAPI.Self,
		Kind,
		Msg,
		RequestID,
		RequestCtx,
	)

	return ActorAPI.finishRequestSend(RequestCtx, RequestID, err)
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
		return INVALID_REQUESTCTX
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

// Создаёт дочернего актора
func (ActorAPI *ActorAPI) SpawnChild(
    ctx context.Context,
    Kind Kind,
    ID ID,
    ActorFactory ActorFactory,
) error {
    return ActorAPI.ActorEngine.spawn(
        ctx,
        ActorAPI.Self,
        Kind,
        ID,
        ActorFactory,
    )
}

// Возвращает AID родителя
func (ActorAPI *ActorAPI) Parent() (AID, bool) {
    ParentAID := ActorAPI.ActorCell.ParentAID

    return ParentAID, ParentAID != ""
}

// Возвращает конкретного ребёнка
func (ActorAPI *ActorAPI) Child(
    Kind Kind,
    ID ID,
) (AID, bool) {
    return ActorAPI.ActorEngine.ActorRegistry.Child(
        ActorAPI.Self,
        SetAID(Kind, ID),
    )
}

// Возвращает всех детей
func (ActorAPI *ActorAPI) Children() []AID {
    return ActorAPI.ActorEngine.ActorRegistry.Children(
        ActorAPI.Self,
    )
}

// Возвращает всех детей указанного Kind
func (ActorAPI *ActorAPI) ChildrenByKind(
    Kind Kind,
) []AID {
    return ActorAPI.ActorEngine.ActorRegistry.ChildrenByKind(
        ActorAPI.Self,
        Kind,
    )
}
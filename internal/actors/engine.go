package actors

import (
	"context"
	"time"
	"uuid"
)

type ActorEngine struct {
	ActorRegistry *ActorRegistry
	EngineConfig  EngineConfig
}

func CreateEngine(
	EngineConfig EngineConfig,
) *ActorEngine {
	return &ActorEngine{
		ActorRegistry: createRegistry(),
		EngineConfig: EngineConfig,
	}
}

//========================================================================
//===                           Create ActorCell                       ===
//========================================================================

func (ActorEngine *ActorEngine) CreateActorCell(
	ActorCtx context.Context,
	cancel context.CancelFunc,
	Kind Kind,
	ParentAID AID,
	ActorFactory ActorFactory,
) *ActorCell {

	Cfg := ActorEngine.ActorRegistry.getKindConfig(Kind)

	ActorCell := &ActorCell{ // Создает ActorCell
		Kind:      Kind,
		ParentAID: ParentAID,
		Actor:     ActorFactory(),
		Mailbox: Mailbox{
			Mails: make(chan Mail, Cfg.MailboxSize),
		},
		PendingRequests: make(map[uuid.UUID]PendingRequest),
		Api: &ActorAPI{
			ActorEngine: ActorEngine,
			Ctx:         ActorCtx,
		},
		cancel: cancel,
		Done:   make(chan struct{}),
	}

	ActorCell.Api.ActorCell = ActorCell

	return ActorCell
}

//========================================================================
//===                           Spawn                                ===
//========================================================================

/*
Создает родительский [ActorCell] (ParentAID == "") и регистрирует его в [ActorRegistry.Actors]

Errors:
  - [AID_ALREADY_TAKEN]
  - [AID_NOT_FOUND]
  - [ACTOR_SYSTEM_SHUTDOWNING]
*/
func (ActorEngine *ActorEngine) Spawn(
	ctx context.Context,
	Kind Kind,
	ID ID,
	ActorFactory ActorFactory,
) error {
	return ActorEngine.spawn(
		ctx,
		nil,
		Kind,
		ID,
		ActorFactory,
	)
}

func (ActorEngine *ActorEngine) spawn(
	ctx context.Context,
	ParentCell *ActorCell,
	Kind Kind,
	ID ID,
	ActorFactory ActorFactory,
) error {
	ActorCtx, cancel := context.WithCancel(context.Background())

	var ParentAID AID

	if ParentCell != nil {
		ParentAID = ParentCell.AID
	}

	ActorCell := ActorEngine.CreateActorCell(
		ActorCtx,
		cancel,
		Kind,
		ParentAID,
		ActorFactory,
	)

	err := ActorEngine.ActorRegistry.Register(ctx, ActorCell, ID, ParentCell) // Добавляет ActorCell в ActorRegistry
	if err != nil {
		cancel()
		return err
	}

	// Запускает ActorCell, внутри горутина Run()
	go func() {
		defer close(ActorCell.Done)

		ActorCell.Run(ActorCtx)
		cancel()

		Children := ActorEngine.ActorRegistry.GetChildrenCellsByParentCell(
			ActorCtx,
			ActorCell,
		)

		for _, Child := range Children {
			<-Child.Done
		}

		_ = ActorEngine.ActorRegistry.unregister(
			context.Background(),
			ActorCell,
		)
	}()
	return nil
}

//========================================================================
//===                           Send                                   ===
//========================================================================

/*
Отправка сообщения в Mailbox конкретного Актора

Принцип: Отправил и забыл

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) Send(
	ctx context.Context,
	To AID,
	Msg ActorMessage,
) error {
	return ActorEngine.send(ctx, "", To, Msg)
}

func (ActorEngine *ActorEngine) send(
	ctx context.Context,
	From AID,
	To AID,
	Msg ActorMessage,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	ActorCell, err := ActorEngine.ActorRegistry.FindActor(ctx, To) // Находит актора по AID
	if err != nil {
		return err
	}

	return ActorCell.Send( // Записывает Mail в Mailbox
		Mail{
			From:    From,
			To:      To,
			Message: Msg,
		},
	)
}

//========================================================================
//===                           Request                                ===
//========================================================================

func (ActorEngine *ActorEngine) getRequestTimeout() time.Duration {
	if ActorEngine.EngineConfig.RequestTimeout > 0 {
		return ActorEngine.EngineConfig.RequestTimeout
	}
	return DEFAULT_REQUEST_TIMEOUT
}

func (ActorEngine *ActorEngine) createRequest(
	ctx context.Context,
	Timeout time.Duration,
) (
	context.Context, // RequestCtx
	context.CancelFunc,
	uuid.UUID, // RequestID
	*ReplyTo,
	error,
) {
	if err := ctx.Err(); err != nil {
		return nil, nil, uuid.Nil(), nil, err
	}

	if Timeout <= 0 {
		Timeout = ActorEngine.getRequestTimeout()
	}

	RequestCtx, cancel := context.WithTimeout(ctx, Timeout)
	RequestID := uuid.NewV7()
	ReplyTo := outerReplyTo(RequestCtx)

	return RequestCtx, cancel, RequestID, ReplyTo, nil
}

func (ActorEngine *ActorEngine) waitResponse(
	RequestCtx context.Context,
	ReplyTo *ReplyTo,
) (ActorMessage, error) {
	select {
	case Resp := <-ReplyTo.replyChan:
		return Resp, nil
	case <-RequestCtx.Done():
		// Если Respond уже попал в в буфер в момент отмены или тайммаута, то все равно заберет
		select {
		case Resp := <-ReplyTo.replyChan:
			return Resp, nil
		default:
			return nil, RequestCtx.Err()
		}
	}
}

/*
Errors:
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) request(
	ctx context.Context,
	From AID,
	ActorCell *ActorCell,
	Msg ActorMessage,
	RequestID uuid.UUID,
	RequestCtx context.Context,
	ReplyTo *ReplyTo,
) error {
	if err := RequestCtx.Err(); err != nil {
		return err
	}

	return ActorCell.Send(
		Mail{
			From:       From,
			To:         ActorCell.AID,
			Message:    Msg,
			Type:       MailRequest,
			RequestID:  RequestID,
			RequestCtx: RequestCtx,
			replyTo:    ReplyTo,
		},
	)
}

/*
Отправляет синхронный Request конкретному Актору по его AID и ждёт ответ.
Предназначен для вызовов извне Actor System.

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) RequestByAID(
	ctx context.Context,
	To AID,
	Msg ActorMessage,
	Timeout time.Duration,
) (ActorMessage, error) {
	RequestCtx, cancel, RequestID, ReplyTo, err := ActorEngine.createRequest(
		ctx,
		Timeout,
	)
	if err != nil {
		return nil, err
	}
	defer cancel()

	err = ActorEngine.requestByAID(
		ctx,
		"",
		To,
		Msg,
		RequestID,
		RequestCtx,
		ReplyTo,
	)
	if err != nil {
		return nil, err
	}

	return ActorEngine.waitResponse(RequestCtx, ReplyTo)
}

/*
Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) requestByAID(
	ctx context.Context,
	From AID,
	To AID,
	Msg ActorMessage,
	RequestID uuid.UUID,
	RequestCtx context.Context,
	ReplyTo *ReplyTo,
) error {
	ActorCell, err := ActorEngine.ActorRegistry.FindActor(ctx, To)
	if err != nil {
		return err
	}

	return ActorEngine.request(
		ctx,
		From,
		ActorCell,
		Msg,
		RequestID,
		RequestCtx,
		ReplyTo,
	)
}

/*
Отправляет синхронный Request Актору по выбранному Kind (через RouterMethod) и ждёт ответ.
Предназначен для вызовов извне Actor System.

Errors:
  - [GROUP_NOT_FOUND]
  - [NO_AVAILABLE_ACTORS]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) RequestByKind(
	ctx context.Context,
	Kind Kind,
	Msg ActorMessage,
	Timeout time.Duration,
) (ActorMessage, error) {
	RequestCtx, cancel, RequestID, ReplyTo, err := ActorEngine.createRequest(
		ctx,
		Timeout,
	)
	if err != nil {
		return nil, err
	}
	defer cancel()

	err = ActorEngine.requestByKind(
		ctx,
		"",
		Kind,
		Msg,
		RequestID,
		RequestCtx,
		ReplyTo,
	)
	if err != nil {
		return nil, err
	}

	return ActorEngine.waitResponse(RequestCtx, ReplyTo)
}

/*
Errors:
  - [GROUP_NOT_FOUND]
*/
func (ActorEngine *ActorEngine) requestByKind(
	ctx context.Context,
	From AID,
	Kind Kind,
	Msg ActorMessage,
	RequestID uuid.UUID,
	RequestCtx context.Context,
	ReplyTo *ReplyTo,
) error {

	ActorCell, err := ActorEngine.ActorRegistry.RouteByKind(ctx, Kind)
	if err != nil {
		return err
	}

	return ActorEngine.request(
		ctx,
		From,
		ActorCell,
		Msg,
		RequestID,
		RequestCtx,
		ReplyTo,
	)
}

/*
Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) respond(
	ctx context.Context,
	From AID,
	To AID,
	Msg ActorMessage,
	RequestID uuid.UUID,
) error {
	ActorCell, err := ActorEngine.ActorRegistry.FindActor(ctx, To)
	if err != nil {
		return err
	}

	return ActorCell.Send(
		Mail{
			From:      From,
			To:        To,
			Message:   Msg,
			Type:      MailResponse,
			RequestID: RequestID,
		},
	)
}

//========================================================================
//===                           Stop                                ===
//========================================================================

/*
Останавливает Актора

Требует заранее найти *ActorCell или []*ActorCell которого нужно остановить
*/
func (ActorEngine *ActorEngine) Stop(
	ctx context.Context,
	ActorCell *ActorCell,
	Graceful bool,
) {
	ActorCell.stopSelf(ctx, Graceful)
	ActorEngine.StopChildren(ctx, ActorCell, Graceful)
}

/*
Останавливает дочерних акторов
*/
func (ActorEngine *ActorEngine) StopChildren(
	ctx context.Context,
	ParentCell *ActorCell,
	Graceful bool,
) {
	Children := ActorEngine.ActorRegistry.GetChildrenCellsByParentCell(ctx, ParentCell)

	for _, Child := range Children {
		ActorEngine.Stop(ctx, Child, Graceful)
	}
}

/*
Ждет пока Актор остановиться

Акторы завершаются параллельно, функия при заверешении всех Акторов возвращает nil
*/
func (ActorEngine *ActorEngine) WaitStopping(
	ctx context.Context,
	ActorCells ...*ActorCell,
) error {
	for _, ActorCell := range ActorCells {
		select {
		case <-ActorCell.Done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}

//========================================================================
//===                           Shutdown                                ===
//========================================================================

/*
Останавливает всех Акторов, ждет пока все Акторы обработют Mailbox
*/
func (ActorEngine *ActorEngine) Shutdown(
	ctx context.Context,
) error {
	ActorCells := ActorEngine.ActorRegistry.RegistryShutdown(ctx)

	for _, ActorCell := range ActorCells {
		ActorCell.stopSelf(ctx, true)
	}

	err := ActorEngine.WaitStopping(ctx, ActorCells...)
	if err != nil {
		for _, ActorCell := range ActorCells {
			ActorCell.stopSelf(ctx, false)
		}

		return err
	}

	return nil
}

//========================================================================
//===                           Configs                                ===
//========================================================================

/*
Создает KindConfig с кастомными Opts

Создает KindGroup, если KindGroup уже существует то ошибка,

Errors:
  - [GROUP_ALREADY_EXISTS]
*/
func (ActorEngine *ActorEngine) AddKindConfig(
	Kind Kind,
	Opts ...KindConfigOpt,
) error {
	Cfg := createKindConfig(Opts...)
	return ActorEngine.ActorRegistry.addKindConfig(Kind, Cfg)
}

/*
Редактирует KindConfig

# Требует уже созданной KindGroup

Требует созданного KindConfig, поэтому либо defaultKindConfig(), либо ручные Opts...

Errors:
  - [GROUP_NOT_FOUND]
*/
func (ActorEngine *ActorEngine) UpdateKindConfig(
	Kind Kind,
	Opts ...KindConfigOpt,
) error {
	return ActorEngine.ActorRegistry.updateKindConfig(Kind, Opts...)
}

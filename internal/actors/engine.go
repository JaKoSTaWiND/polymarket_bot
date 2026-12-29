package actors

import (
	"context"
	"time"
	"uuid"

	actors_config "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/config"
)

type ActorEngine struct {
	ActorConfig   *actors_config.ActorConfig
	ActorRegistry *ActorRegistry
}

//========================================================================
//===                           Get Mailbox Size                       ===
//========================================================================

/*
Получает MailboxSize от Kind актора

По дефолту MailboxSize = 10000
*/
func (ActorEngine *ActorEngine) GetMailboxSize(
	Kind Kind,
) int {
	const DefaultMailboxSize = 10000

	Config := ActorEngine.ActorConfig
	if Config == nil {
		return DefaultMailboxSize
	}

	// switch Kind {
	// case BudgetActorKind:
	// 	return Config.Budget.MailboxSize

	// case MarketManagerActor:
	// 	return Config.MarketManager.MailboxSize

	// default:
		return DefaultMailboxSize
	// }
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

	ActorCell := &ActorCell{ // Создает ActorCell
		Kind:      Kind,
		ParentAID: ParentAID,
		Actor:     ActorFactory(),
		Mailbox: Mailbox{
			Mails: make(chan Mail, ActorEngine.GetMailboxSize(Kind)),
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

func (ActorEngine *ActorEngine) createRequest(
	ctx context.Context,
	Timeout time.Duration,
) (
	context.Context, // RequestCtx
	context.CancelFunc,
	uuid.UUID, // RequestID
	chan ActorMessage, // replyChan
	error,
) {
	if err := ctx.Err(); err != nil {
		return nil, nil, uuid.Nil(), nil, err
	}

	if Timeout <= 0 {
		Timeout = 5 * time.Second
	}

	RequestCtx, cancel := context.WithTimeout(ctx, Timeout)
	RequestID := uuid.NewV7()
	replyChan := make(chan ActorMessage, 1)

	return RequestCtx, cancel, RequestID, replyChan, nil
}

func (ActorEngine *ActorEngine) waitResponse(
	RequestCtx context.Context,
	ReplyChan chan ActorMessage,
) (ActorMessage, error) {
	select {
	case Resp := <-ReplyChan:
		return Resp, nil
	case <-RequestCtx.Done():
		return nil, RequestCtx.Err()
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
	ReplyChan chan ActorMessage,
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
			replyChan:  ReplyChan,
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
	RequestCtx, cancel, RequestID, ReplyChan, err := ActorEngine.createRequest(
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
		ReplyChan,
	)
	if err != nil {
		return nil, err
	}

	return ActorEngine.waitResponse(RequestCtx, ReplyChan)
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
	ReplyChan chan ActorMessage,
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
		ReplyChan,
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
	RequestCtx, cancel, RequestID, ReplyChan, err := ActorEngine.createRequest(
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
		ReplyChan,
	)
	if err != nil {
		return nil, err
	}

	return ActorEngine.waitResponse(RequestCtx, ReplyChan)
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
	ReplyChan chan ActorMessage,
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
		ReplyChan,
	)
}

/*
Errors:
  - [AID_NOT_FOUND]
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

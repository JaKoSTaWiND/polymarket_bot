package actors

import (
	"context"
	"uuid"

	actors_config "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/config"
)

type ActorEngine struct {
	ActorConfig   *actors_config.ActorConfig
	ActorRegistry *ActorRegistry
}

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

	switch Kind {
	case BudgetActorKind:
		return Config.Budget.MailboxSize

	case MarketManagerActor:
		return Config.MarketManager.MailboxSize

	default:
		return DefaultMailboxSize
	}
}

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

/*
Создает [ActorCell] и регистрирует его в [ActorRegistry.Actors]

Errors:
  - [AID_ALREADY_TAKEN]
  - [AID_NOT_FOUND]
  - [ACTOR_SYSTEM_SHUTDOWNING]
*/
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

/*
Отправка сообщения в Mailbox конкретного Актора

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) Send(
	ctx context.Context,
	From AID,
	To AID,
	Msg ActorMessage,
) error {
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

/*
Errors:
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) sendRequest(
	RequestCtx context.Context,
	From AID,
	ActorCell *ActorCell,
	Msg ActorMessage,
	RequestID uuid.UUID,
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
		},
	)
}

/*
Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) RequestByAID(
	ctx context.Context,
	From AID,
	To AID,
	Msg ActorMessage,
	RequestID uuid.UUID,
	RequestCtx context.Context,
) error {
	ActorCell, err := ActorEngine.ActorRegistry.FindActor(ctx, To)
	if err != nil {
		return err
	}

	return ActorEngine.sendRequest(
		RequestCtx,
		From,
		ActorCell,
		Msg,
		RequestID,
	)
}

/*
Errors:
  - [GROUP_NOT_FOUND]
*/
func (ActorEngine *ActorEngine) RequestByKind(
	ctx context.Context,
	From AID,
	Kind Kind,
	Msg ActorMessage,
	RequestID uuid.UUID,
	RequestCtx context.Context,
) error {

	ActorCell, err := ActorEngine.ActorRegistry.RouteByKind(ctx, Kind)
	if err != nil {
		return err
	}

	return ActorEngine.sendRequest(
		RequestCtx,
		From,
		ActorCell,
		Msg,
		RequestID,
	)
}

/*
Errors:
  - [AID_NOT_FOUND]
*/
func (ActorEngine *ActorEngine) Respond(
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

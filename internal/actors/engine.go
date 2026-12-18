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

func (ActorEngine *ActorEngine) CreateActorCell(
	ActorCtx context.Context,
	cancel context.CancelFunc,
	Kind Kind,
	ActorFactory ActorFactory,
) *ActorCell {
	ActorCell := &ActorCell{ // Создает ActorCell
		Kind:  Kind,
		Actor: ActorFactory(),
		Mailbox: Mailbox{
			Mails: make(chan Mail, 16), // Создает Mailbox на 16 сообщений
		},
		PendingRequests: make(map[uuid.UUID]PendingRequest),
		Api: &ActorAPI{
			ActorEngine: ActorEngine,
			Ctx:         ActorCtx,
		},
		Cancel: cancel,
		Done:   make(chan struct{}),
	}

	ActorCell.Api.ActorCell = ActorCell

	return ActorCell
}

/*
Создает ActorCell и регистрирует его в ActorRegistry.Actors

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
	ActorCtx, cancel := context.WithCancel(context.Background())

	ActorCell := ActorEngine.CreateActorCell(
		ActorCtx,
		cancel,
		Kind,
		ActorFactory,
	)

	err := ActorEngine.ActorRegistry.Register(ctx, ActorCell, ID) // Добавляет ActorCell в ActorRegistry
	if err != nil {
		cancel()
		return err
	}

	// Запускает ActorCell, внутри горутина Run()
	go func() {
		defer close(ActorCell.Done)
		defer cancel()

		ActorCell.Run(ActorCtx)
		_ = ActorEngine.ActorRegistry.Unregister(context.Background(), ActorCell.AID)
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
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorEngine *ActorEngine) Request(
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

	err = ActorCell.Send( // Отправка Mail конкретному Актору
		Mail{
			From:       From,
			To:         To,
			Message:    Msg,
			Type:       MailRequest,
			RequestID:  RequestID,
			RequestCtx: RequestCtx,
		},
	)
	if err != nil {
		return err
	}

	return nil
}

func (ActorEngine *ActorEngine) RequestByKind(
	ctx context.Context,
	Kind Kind,
	Msg ActorMessage,
	From AID,
	RequestID uuid.UUID,
	RequestCtx context.Context,
) error {

	ActorCell, err := ActorEngine.ActorRegistry.Route(ctx, Kind)
	if err != nil {
		return err
	}

	if err := RequestCtx.Err(); err != nil {
		return err
	}

	err = ActorCell.Send(
		Mail{
			From:       From,
			To:         ActorCell.AID,
			Message:    Msg,
			Type:       MailRequest,
			RequestID:  RequestID,
			RequestCtx: RequestCtx,
		},
	)

	if err != nil {
		return err
	}
	return nil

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
*/
func (ActorEngine *ActorEngine) Stop(
	ctx context.Context,
	AID AID,
	Graceful bool,
) error {
	ActorCell, err := ActorEngine.ActorRegistry.FindActor(ctx, AID) // Поиск Актора по AID
	if err != nil {
		return err
	}

	ActorCell.Stop(Graceful) // Остановка Актора

	select {
	case <-ActorCell.Done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

/*
Останавливает всех Акторов, ждет пока все Акторы обработют Mailbox
*/
func (ActorEngine *ActorEngine) Shutdown(
	ctx context.Context,
) error {
	ActorCells := ActorEngine.ActorRegistry.RegistryShutdown((ctx))

	for _, ActorCell := range ActorCells { // Остановка всех Акторов
		ActorCell.Stop(true)
	}

	for _, ActorCell := range ActorCells { // Ожидание пока все Акторы не завершатся
		select {
		case <-ActorCell.Done:
		case <-ctx.Done():
			for _, Cell := range ActorCells {
				Cell.Stop(false)
			}
			return ctx.Err()
		}
	}

	return nil
}

package actors

import "context"

type ActorEngine struct {
	ActorRegistry *ActorRegistry
}

func (ActorEngine *ActorEngine) Spawn(
	ctx context.Context,
	AID AID,
	ActorFactory ActorFactory,
) error {
	ctx, cancel := context.WithCancel(context.Background())

	ActorCell := &ActorCell{ // Создает ActorCell
		AID:   AID,
		Actor: ActorFactory(),
		Mailbox: Mailbox{
			Mails: make(chan Mail, 16), // Создает Mailbox на 16 сообщений
		},
		Api: &ActorAPI{
			Self:        AID,
			ActorEngine: ActorEngine,
		},
		Cancel: cancel,
		Done:   make(chan struct{}),
	}

	err := ActorEngine.ActorRegistry.Register(ctx, ActorCell) // Добавляет ActorCell в ActorRegistry
	if err != nil {
		cancel()
		return err
	}

	// Запускает ActorCell, внутри горутина Run()
	go func() {
		defer close(ActorCell.Done)

		ActorCell.Run(ctx)
		_ = ActorEngine.ActorRegistry.Unregister(context.Background(), ActorCell.AID)
	}()
	return nil
}

/*
Отправка сообщения в Mailbox конкретного Актора

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
*/
func (ActorEngine *ActorEngine) Send(
	ctx context.Context,
	From AID,
	To AID,
	Msg any,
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

func (ActorEngine *ActorEngine) Stop(
	ctx context.Context,
	AID AID,
	Graceful bool,
) error {
	ActorCell, err := ActorEngine.ActorRegistry.FindActor(ctx, AID) // Поиск Актора по AID
	if err != nil {
		return err
	}

	ActorCell.Stop(ctx, Graceful) // Остановка Актора

	select {
	case <-ActorCell.Done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}

}

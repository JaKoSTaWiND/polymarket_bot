package actors

import "context"

type ActorEngine struct {
	ActorRegistry *ActorRegistry
}

func (ActorEngine *ActorEngine) Spawn(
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
		Done: make(chan struct{}),
	}

	err := ActorEngine.ActorRegistry.Register(ActorCell) // Добавляет ActorCell в ActorRegistry
	if err != nil {
		cancel()
		return err
	}

	ActorCell.Launch(ctx) // Запускает ActorCell, внутри горутина Run()	

	return nil
}

/*
Отправка сообщения в Mailbox конкретного Актора

Errors:
  - [AID_NOT_FOUND]
  - [MAILBOX_IS_FULL]
*/
func (ActorEngine *ActorEngine) Send(
	From AID,
	To AID,
	Msg any,
) error {
	ActorCell, err := ActorEngine.ActorRegistry.FindActor(To) // Находит актора по AID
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

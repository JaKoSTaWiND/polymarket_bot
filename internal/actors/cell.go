package actors

import (
	"context"
	"errors"
	"sync"
	"time"
	"uuid"
)

var (
	MAILBOX_IS_FULL = errors.New("Mailbox полный")
	MAIL_NOT_SENDED = errors.New("Не удалось записать Mail в MailBox")
)

type ActorCell struct {
	AID             AID
	Actor           ActorI
	Mailbox         Mailbox
	PendingRequests map[uuid.UUID]PendingRequest
	Api             *ActorAPI

	AcceptMails sync.Mutex
	Stopping    bool

	Cancel context.CancelFunc
	Done   chan struct{}
}

func (ActorCell *ActorCell) Launch(
	ctx context.Context,
) {
	go ActorCell.Run(ctx)
}

func (ActorCell *ActorCell) Run(
	ctx context.Context,
) {
	for {
		select {
		case Mail, ok := <-ActorCell.Mailbox.Mails:
			if !ok || ctx.Err() != nil { // При отмене select всё ещё может выбрать готовое сообщение
				return
			}
			Api := *ActorCell.Api // Копия структуры для асинхоронного выполнения
			Api.Sender = Mail.From
			Api.RequestID = Mail.RequestID
			ActorCell.Actor.Receive(&Api, Mail.Message)

		case <-ctx.Done():
			return
		}
	}
}

/*
Записывает Mail в ActorCell.Mailbox

Errors:
  - [MAILBOX_IS_FULL]
  - [MAIL_NOT_SENDED]
*/
func (ActorCell *ActorCell) Send(
	Mail Mail,
) error {
	ActorCell.AcceptMails.Lock()
	defer ActorCell.AcceptMails.Unlock()

	if ActorCell.Stopping {
		return MAIL_NOT_SENDED
	}

	select {
	case ActorCell.Mailbox.Mails <- Mail:
		return nil
	default:
		return MAILBOX_IS_FULL
	}
}

// Записывает Запрос в PendingRequests
func (ActorCell *ActorCell) RegisterPendingRequest(
	ctx context.Context,
	To AID,
	Msg ActorMessage,
	Timeout time.Duration,
	RequestID uuid.UUID,
) {
	if Timeout <= 0 {
		Timeout = 5 * time.Second
	}

	PendingRequest := PendingRequest{
		To:       To,
		Message:  Msg,
		Deadline: time.Now().Add(Timeout),
	}

	ActorCell.PendingRequests[RequestID] = PendingRequest
}

func (ActorCell *ActorCell) Stop(
	ctx context.Context,
	Graceful bool,
) {
	ActorCell.AcceptMails.Lock()
	defer ActorCell.AcceptMails.Unlock()

	if ActorCell.Stopping {
		return
	}

	ActorCell.Stopping = true

	if Graceful {
		close(ActorCell.Mailbox.Mails) // Закрывает принятие новых Mail, оставшиеся доступны для чтения
		return
	}

	ActorCell.Cancel()
}

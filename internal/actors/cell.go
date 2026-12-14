package actors

import (
	"context"
	"errors"
	"sync"
	"time"
	"uuid"

	actors_messages "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/messages"
)

var (
	MAILBOX_IS_FULL = errors.New("Mailbox полный")
	MAIL_NOT_SENDED = errors.New("Не удалось записать Mail в MailBox")
)

type ActorCell struct {
	AID     AID
	Actor   ActorI
	Mailbox Mailbox

	PendingRequests map[uuid.UUID]PendingRequest
	PendingMutex    sync.Mutex

	Api *ActorAPI

	AcceptMails sync.Mutex
	Stopping    bool

	Cancel context.CancelFunc
	Done   chan struct{}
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

			if Mail.Type == MailRequest &&
				Mail.RequestCtx != nil &&
				Mail.RequestCtx.Err() != nil {
				continue
			}
			
			if Mail.Type == MailResponse && !ActorCell.AcceptResponse(Mail) {
				continue
			}

			Api := *ActorCell.Api // Копия структуры для асинхоронного выполнения
			Api.Sender = Mail.From
			Api.RequestID = Mail.RequestID
			Api.RequestCtx = Mail.RequestCtx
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
) context.Context {
	if Timeout <= 0 {
		Timeout = 5 * time.Second
	}

	RequestCtx, cancel := context.WithTimeout(ctx, Timeout)

	PendingRequest := PendingRequest{
		To:            To,
		Message:       Msg,
		RequestCtx:    RequestCtx,
		RequestCancel: cancel,
	}

	ActorCell.PendingMutex.Lock()
	ActorCell.PendingRequests[RequestID] = PendingRequest
	ActorCell.PendingMutex.Unlock()

	return RequestCtx
}

// Регистрирует обработчик дя завершения контекста Request при таймауте
func (ActorCell *ActorCell) WatchRequestTimeout(
	RequestCtx context.Context,
	RequestID uuid.UUID,
) {
	context.AfterFunc(
		RequestCtx,
		func() {
			if !ActorCell.UnregisterPendingRequest(RequestID) {
				return
			}

			switch RequestCtx.Err() {
			case context.DeadlineExceeded:
				err := ActorCell.Send(
					Mail{
						From:      ActorCell.AID,
						To:        ActorCell.AID,
						Type:      MailTimeout,
						RequestID: RequestID,
						Message: &actors_messages.TimeoutResponse{
							RequestID: RequestID,
						},
					},
				)

				if err != nil {
					return
				}
			case context.Canceled:
				return
			}
		},
	)
}

// 
func (ActorCell *ActorCell) AcceptResponse(
	Mail Mail,
) bool {
	ActorCell.PendingMutex.Lock()
	defer ActorCell.PendingMutex.Unlock()
	
	RequestID := Mail.RequestID
	
	PendingRequest, exists := ActorCell.PendingRequests[RequestID]
	if !exists {
		return false
	}
	
	if PendingRequest.To != Mail.From {
		return false
	}
	
	if PendingRequest.RequestCtx.Err() != nil {
		return false
	}
	
	delete(ActorCell.PendingRequests, RequestID)
	PendingRequest.RequestCancel()
	
	return true	
}

// Удаляет PendingRequest при получении ответа или при отмене RequestCtx
func (ActorCell *ActorCell) UnregisterPendingRequest(
	RequestID uuid.UUID,
) bool {
	ActorCell.PendingMutex.Lock()
	defer ActorCell.PendingMutex.Unlock()

	PendingRequest, exists := ActorCell.PendingRequests[RequestID]
	if !exists {
		return false
	}

	delete(ActorCell.PendingRequests, RequestID)
	PendingRequest.RequestCancel()
	return true
}

// Останавливает Актора, блокает Mailbox дя новых Mail
func (ActorCell *ActorCell) Stop(
	ctx context.Context,
	Graceful bool,
) {
	ActorCell.AcceptMails.Lock()
	defer ActorCell.AcceptMails.Unlock()

	if ActorCell.Stopping {
		if !Graceful {
			ActorCell.Cancel()
		}
		return
	}

	ActorCell.Stopping = true

	if Graceful {
		close(ActorCell.Mailbox.Mails) // Закрывает принятие новых Mail, оставшиеся доступны для чтения
		return
	}

	ActorCell.Cancel()
}

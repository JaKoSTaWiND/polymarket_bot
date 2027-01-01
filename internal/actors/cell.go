package actors

import (
	"context"
	"sync"
	"time"
	"uuid"
)

type ActorCell struct {
	AID       AID
	Kind      Kind
	ParentAID AID
	Children  []AID
	Actor     ActorI
	Mailbox   Mailbox

	PendingRequests map[uuid.UUID]PendingRequest
	PendingMutex    sync.Mutex
	pendingClosed   bool

	Api *ActorAPI

	AcceptMails sync.Mutex
	Stopping    bool

	cancel context.CancelFunc
	Done   chan struct{}
}

func (ActorCell *ActorCell) Run(
	ctx context.Context,
) {
	defer ActorCell.clearPendingRequests()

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
			Api.replyTo = Mail.replyTo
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
	Timeout time.Duration,
	RequestID uuid.UUID,
) (context.Context, error) {
	if Timeout <= 0 {
		Timeout = DEFAULT_REQUEST_TIMEOUT
	}

	ActorCell.PendingMutex.Lock()
	defer ActorCell.PendingMutex.Unlock()

	if ActorCell.pendingClosed {
		return nil, context.Canceled
	}

	RequestCtx, cancel := context.WithTimeout(ctx, Timeout)

	ActorCell.PendingRequests[RequestID] = PendingRequest{
		RequestCtx:    RequestCtx,
		RequestCancel: cancel,
	}

	return RequestCtx, nil
}

// Регистрирует обработчик для завершения контекста Request при таймауте
func (ActorCell *ActorCell) WatchRequestTimeout(
	RequestCtx context.Context,
	RequestID uuid.UUID,
) {
	context.AfterFunc(
		RequestCtx,
		func() {
			if !ActorCell.UnregisterPendingRequest(RequestID) { // Проверяет актуальность Request
				return
			}

			switch RequestCtx.Err() { // Устанавливает причину завершения Request
			case context.DeadlineExceeded:
				err := ActorCell.Send( // Send самому себе о том, что Request закончился по Timeout
					Mail{
						From:      ActorCell.AID,
						To:        ActorCell.AID,
						Type:      MailTimeout,
						RequestID: RequestID,
						Message: &TimeoutResponse{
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

func (ActorCell *ActorCell) clearPendingRequests() {
	ActorCell.PendingMutex.Lock()
	ActorCell.pendingClosed = true
	Pending := ActorCell.PendingRequests
	ActorCell.PendingRequests = nil
	ActorCell.PendingMutex.Unlock()

	for _, Req := range Pending {
		Req.RequestCancel()
	}
}

// Останавливает Актора, блокает Mailbox для новых Mail
func (ActorCell *ActorCell) stopSelf(
	ctx context.Context,
	Graceful bool,
) {
	ActorCell.AcceptMails.Lock()
	defer ActorCell.AcceptMails.Unlock()

	if ActorCell.Stopping {
		if !Graceful {
			ActorCell.cancel()
		}
		return
	}

	ActorCell.Stopping = true

	if Graceful {
		close(ActorCell.Mailbox.Mails) // Закрывает принятие новых Mail, оставшиеся доступны для чтения
		return
	}

	ActorCell.cancel()
}

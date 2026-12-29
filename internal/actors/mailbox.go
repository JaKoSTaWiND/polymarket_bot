package actors

import (
	"context"
	"uuid"
)

type MailType uint8

const (
	Send MailType = iota
	MailRequest
	MailResponse
	MailTimeout
)

type Mail struct { // Метаданные для сообщений
	From       AID // AID отправителя
	To         AID // AID получателя
	Message    ActorMessage
	Type       MailType
	RequestID  uuid.UUID
	RequestCtx context.Context
	replyChan  chan ActorMessage
}

type Mailbox struct {
	Mails chan Mail
}
type PendingRequest struct {
	Message       ActorMessage
	RequestCtx    context.Context
	RequestCancel context.CancelFunc
}

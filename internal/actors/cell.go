package actors

import (
	"context"
	"errors"
)

var (
	MAILBOX_IS_FULL = errors.New("Mailbox полный")
)

type ActorCell struct {
	AID     AID
	Actor   ActorI
	Mailbox Mailbox
	Api     *ActorAPI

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
	defer close(ActorCell.Done)

	for {
		select {
		case Mail, ok :=  <-ActorCell.Mailbox.Mails:
			if !ok {
				return
			}
			Api := *ActorCell.Api
			Api.Sender = Mail.From
			ActorCell.Actor.Receive(&Api, Mail.Message)

		case <- ctx.Done():
			return 
		}
	}
}

/*
Записывает Mail в ActorCell.Mailbox

Errors:
	- [MAILBOX_IS_FULL]
*/
func (ActorCell *ActorCell) Send(
	Mail Mail,
) error {
	select {
	case ActorCell.Mailbox.Mails <- Mail:
		return nil
	default:
		return MAILBOX_IS_FULL
	}
}

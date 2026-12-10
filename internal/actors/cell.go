package actors

import "context"

type ActorCell struct {
	AID AID
	Actor ActorI
	Mailbox Mailbox
	Api *ActorAPI
	ActorFactory ActorFactory

	Cancel context.CancelFunc
	Done chan struct{}
}
package actors

type ActorI interface {
	Receive(Api *ActorAPI, Message ActorMessage)
}

type ActorFactory func() ActorI

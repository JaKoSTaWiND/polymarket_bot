package actors

type ActorI interface {
	Receive(Api *ActorAPI, Mail any)
}

type ActorFactory func() ActorI

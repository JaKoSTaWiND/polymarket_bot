package actors

type ActorAPI struct {
	Self AID
	ActorEngine *ActorEngine
}

func (ActorAPI *ActorAPI) Send(To AID, Msg any) error 
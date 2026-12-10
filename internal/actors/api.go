package actors

type ActorAPI struct {
	Self        AID
	Sender      AID
	ActorEngine *ActorEngine
}

func (ActorAPI *ActorAPI) Send(To AID, Msg any) error {
	return ActorAPI.ActorEngine.Send(
		ActorAPI.Self,
		To,
		Msg,
	)
}

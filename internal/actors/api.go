package actors

import "context"

type ActorAPI struct {
	Self        AID
	Sender      AID
	ActorEngine *ActorEngine
}

func (ActorAPI *ActorAPI) Send(ctx context.Context, To AID, Msg any) error {
	return ActorAPI.ActorEngine.Send(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
	)
}

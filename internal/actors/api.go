package actors

import "context"

type ActorAPI struct {
	Self        AID
	Sender      AID
	ActorEngine *ActorEngine
	Ctx         context.Context // Отменяется при Stop(..., false) или после выхода из Run.
}

func (ActorAPI *ActorAPI) Send(ctx context.Context, To AID, Msg any) error {
	return ActorAPI.ActorEngine.Send(
		ctx,
		ActorAPI.Self,
		To,
		Msg,
	)
}

package actors

type ActorEngine struct {
	ActorRegistry *ActorRegistry
}

func (ActorEngine *ActorEngine) Spawn(
	AID AID,
	ActorFactory ActorFactory,
) error {
	ActorCell := &ActorCell{
		AID:   AID,
		Actor: ActorFactory(),
	}

	err := ActorEngine.ActorRegistry.Register(ActorCell)
	if err != nil {
		return err
	}

	return nil
}

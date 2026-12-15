package di_actors

import (
	"github.com/JaKoSTaWiND/polymarket_bot/internal/actors"
	"go.uber.org/fx"
)

func CreateActorEngine(
) *actors.ActorEngine {
	return &actors.ActorEngine{
		ActorRegistry: &actors.ActorRegistry{
			Actors: make(map[actors.AID]*actors.ActorCell),
			Groups: make(map[actors.Kind]*actors.ActorGroup),
		},
	}
}

func ActorEngineProvider() fx.Option {
	return fx.Provide(CreateActorEngine)
}
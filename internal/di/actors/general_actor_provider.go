package di_actors

import (
	"log/slog"

	actors_general "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/general"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
	"go.uber.org/fx"
)

func CreateGeneralActor(
	Logger *slog.Logger,
	GeneralActorState *states.GeneralActorState,
	Apis *states.ApisState,
	SDKEngine sdk_engines.SDKEngineI,
) *actors_general.GeneralActor {
	return &actors_general.GeneralActor{
		Logger:            Logger,
		GeneralActorState: GeneralActorState,
		Apis:              Apis,
		SDKEngine:         SDKEngine,
	}
}

func GeneralActorProvider() fx.Option {
	return fx.Provide(CreateGeneralActor)
}

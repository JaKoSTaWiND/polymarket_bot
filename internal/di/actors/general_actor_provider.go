package di_actors

import (
	"log/slog"

	actors_general "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/general"
	actors_general_channel_sessions "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/general/channel_sessions"
	actors_general_market_actor_manager "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/general/managers/market_actor_manager"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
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

		UserChannelSession: &actors_general_channel_sessions.UserChannelSession{
			SDKEngine:         SDKEngine,
			UserChannelEvents: make(chan sdk_api_websocket.UserChannelEvent),
		},

		// MarketChannelSession

		MarketActorManager: &actors_general_market_actor_manager.MarketActorManager{
			UserChannelEvents:   make(chan sdk_api_websocket.UserChannelEvent),
			MarketChannelEvents: make(chan sdk_api_websocket.MarketChannelEvent),
		},
	}
}

func GeneralActorProvider() fx.Option {
	return fx.Provide(CreateGeneralActor)
}

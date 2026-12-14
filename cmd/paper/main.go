package main

import (
	"log"

	"github.com/JaKoSTaWiND/polymarket_bot/internal"
	actors_general "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/general"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/di"
	di_actors "github.com/JaKoSTaWiND/polymarket_bot/internal/di/actors"
	di_lifecycle "github.com/JaKoSTaWiND/polymarket_bot/internal/di/lifecycle"
	di_observability "github.com/JaKoSTaWiND/polymarket_bot/internal/di/observability"
	di_sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/di/sdk/api"
	di_sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/di/sdk/engines"
	di_states "github.com/JaKoSTaWiND/polymarket_bot/internal/di/states"
	di_transport_http "github.com/JaKoSTaWiND/polymarket_bot/internal/di/transport/http"
	di_transport_ws "github.com/JaKoSTaWiND/polymarket_bot/internal/di/transport/ws"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/lifecycle"
	"go.uber.org/fx"
)

func main() {
	BoostrapSettings, err := internal.LoadBootstrapSettings()
	if err != nil {
		log.Fatal(err)
	}

	App := fx.New(
		di.BootstrapSettingsProvider(&BoostrapSettings), // Boostrap Settings

		// OBSERVABILITY
		di_observability.LoggerProvider(), // Logger

		// TRANSPORT
		di_transport_ws.WSDialerProvider(),     // Websocker
		di_transport_http.HttpClientProvider(), // HTTP Client
		//место под http server

		// STATES
		di_states.GeneralActorStateProvider(), // General State
		di_states.ApisStateProvider(),         // APIs State

		// SDK
		di_sdk_api.SDKClientProvider(),          // SDK Client
		di_sdk_engines.SDKPaperEngineProvider(), // SDK Paper Engine

		// LIFECYCLE
		fx.Provide(di_lifecycle.LifecycleProvider), // Lifecycle

		// ACTORS
		di_actors.ActorEngineProvider(), // Actor Engine
		di_actors.GeneralActorProvider(), // General Actor

		// StartBot
		fx.Invoke(func(lc fx.Lifecycle, Lifecycle *lifecycle.Lifecycle, GeneralActor *actors_general.GeneralActor) {
			lc.Append(fx.Hook{OnStart: Lifecycle.StartBot})
			lc.Append(fx.Hook{OnStart: GeneralActor.StartTrading})
		}),
	)

	App.Run()
}

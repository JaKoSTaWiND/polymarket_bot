package actors_general

import (
	"log/slog"

	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
)

type GeneralActor struct {
	Logger       *slog.Logger
	GeneralState *states.GeneralState
	Apis         *states.ApisState
	SDKEngine    sdk_engines.SDKEngineI
}
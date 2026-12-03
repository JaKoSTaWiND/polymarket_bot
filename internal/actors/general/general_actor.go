package actors_general

import (
	"context"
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

func (GeneralActor *GeneralActor) StartBot(ctx context.Context) error {
	Logger := GeneralActor.Logger.With("operation", "GeneralActor.StartBot")
	err := GeneralActor.GetBotBalance(ctx)
	if err != nil {
		return err
	}
	Logger.InfoContext(
		ctx, "GeneralActor запустил функцию StartBot",
)

	// подписаться на userchannel

	return nil
}

// func CreateMarketActor
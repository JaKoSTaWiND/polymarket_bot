package actors_general

import (
	"context"
	"log/slog"

	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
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

	// получение баланса
	err := GeneralActor.GetBotBalance(ctx)
	if err != nil {
		return err
	}
	Logger.InfoContext(
		ctx, "GeneralActor запустил функцию StartBot",
	)

	// подписка на User Channel
	Req := sdk_api_websocket.UserChannelSubscriptionRequest{
		Type: "user",
	}
	Req.Auth.ApiKey = GeneralActor.Apis.PolyApiKey
	Req.Auth.Secret = GeneralActor.Apis.PolySecret
	Req.Auth.Passphrase = GeneralActor.Apis.PolyPassphrase

	err = GeneralActor.SDKEngine.ConnectUserChannel(ctx, Req)
	if err != nil {
		return err
	}

	return nil
}

// func CreateMarketActor

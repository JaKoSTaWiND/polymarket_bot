package actors_general

import (
	"context"
	"fmt"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/entities"
	"github.com/gorilla/websocket"
)

/*==================================================== OTHER ====================================================*/

// Get Bot Balance
func (GeneralActor *GeneralActor) GetBotBalance(ctx context.Context) error {
	WalletAddress := GeneralActor.Apis.PolyWalletAddress

	Balance, err := GeneralActor.SDKEngine.GetBalance(ctx, WalletAddress)
	if err != nil {
		err = fmt.Errorf("%w для кошелька %s: %w", GET_BALANCE_ERR, WalletAddress, err)
		GeneralActor.Logger.ErrorContext(
			ctx, "не удалось обновить баланс бота",
			"error", err,
		)
		return err
	}

	GeneralActor.GeneralActorState.Balance = Balance
	GeneralActor.Logger.InfoContext(
		ctx, "Баланс бота получен",
		"balance", Balance,
	)

	return nil
}

/*==================================================== MARKETS ====================================================*/

func (GeneralActor *GeneralActor) GetMarketByID(ctx context.Context, MarketID string) (entities.Market, error) {
	return GeneralActor.SDKEngine.GetMarketByID(ctx, MarketID)
}

/*==================================================== WEBSOCKET ====================================================*/

/*---- USER CHANNEL ----*/

func (GeneralActor *GeneralActor) ConnectUserChannel(ctx context.Context) (*websocket.Conn, error) {
	return GeneralActor.SDKEngine.ConnectUserChannel(
		ctx,
		GeneralActor.Apis.PolyApiKey,
		GeneralActor.Apis.PolySecret,
		GeneralActor.Apis.PolyPassphrase,
	)
}

/*---- MARKET CHANNEL ----*/

func (GeneralActor *GeneralActor) ConnectMarketChannel(
	ctx context.Context,
	AssetIDS []string,
	InitialDump bool,
	CustomFeatureEnabled bool,
) (*websocket.Conn, error) {
	return GeneralActor.SDKEngine.ConnectMarketChannel(
		ctx,
		AssetIDS,
		InitialDump,
		CustomFeatureEnabled,
	)
}


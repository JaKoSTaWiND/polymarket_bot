package actors_general

import (
	"context"
	"fmt"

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



/*==================================================== WEBSOCKET ====================================================*/

// Connect User Channel
func (GeneralActor *GeneralActor) ConnectUserChannel(ctx context.Context) (*websocket.Conn, error) {
	return GeneralActor.SDKEngine.ConnectUserChannel(
		ctx,
		GeneralActor.Apis.PolyApiKey,
		GeneralActor.Apis.PolySecret,
		GeneralActor.Apis.PolyPassphrase,
	)
}

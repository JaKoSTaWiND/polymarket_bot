package actors_general

import (
	"context"
	"fmt"
)

// Get Bot Balance
func (GeneralActor *GeneralActor) GetBotBalance(ctx context.Context) error {
	WalletAddress := GeneralActor.Apis.PolyWalletAddress

	Balance, err := GeneralActor.SDKEngine.GetBalance(ctx, WalletAddress)
	if err != nil {
		err = fmt.Errorf("%w для кошелька %s: %w", GET_BALANCE_ERR, WalletAddress, err)
		Logger.ErrorContext(
			ctx, "не удалось обновить баланс бота",
			"error", err,
		)
		return err
	}

	GeneralActor.GeneralState.Balance = Balance
	Logger.InfoContext(
		ctx, "Баланс бота получен",
		"balance", Balance,
	)

	return nil
}

func (GeneralActor *GeneralActor) ConnectUserChannel(ctx context.Context) error {
	Req := 
}

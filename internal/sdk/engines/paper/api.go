package sdk_engines_paper

import (
	"context"

	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
)

/*==================================================== OTHER ====================================================*/

func (SDKPaperEngine *SDKPaperEngine) GetBalance(ctx context.Context, WalletAddress string) (int64, error) {
	// WalletAddress := SDKPaperEngine.BootstrapSettings.PolyWalletAddress // ! передается из актора а не внутри функции

	// BalanceHexStr, err := SDKPaperEngine.SDKClient.GetBalance(ctx, WalletAddress)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось получить баланс от API Polygon")
	// }

	// Balance, err := SDKPaperEngine.SDKEngine.FromHexStr(ctx, BalanceHexStr)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось форматировать баланс из HexStr")
	// }

	// return Balance, nil
	Balance, err := SDKPaperEngine.SDKEngine.FromInt(ctx, 10_000)
	if err != nil {
		SDKPaperEngine.Logger.ErrorContext(
			ctx, "Не удалось получить баланс от SDKPaperEngine",
			"error", err,
		)
		return 0, err
	}
	return Balance, err // дает 10_000 долларов на счет
}

/*==================================================== WEBSOCKET ====================================================*/

func (SDKPaperEngine *SDKPaperEngine) OnUserChannelMessage(ctx context.Context, Event sdk_api_websocket.UserChannelEvent) error {
	switch Msg := Event.(type) {
	case *sdk_api_websocket.UserChannelOrderEvent:
		SDKPaperEngine.Logger.DebugContext(
			ctx, "Получен Order",
			"order_id", Msg.OrderID,
		)
	case *sdk_api_websocket.UserChannelTradeEvent:
		SDKPaperEngine.Logger.DebugContext(
			ctx, "Получен Trade",
			"trade_id", Msg.TradeID,
		)
	}
	return nil

}

func (SDKPaperEngine *SDKPaperEngine) ConnectUserChannel(ctx context.Context, Req sdk_api_websocket.UserChannelSubscriptionRequest) error {
	return SDKPaperEngine.SDKClient.ConnectUserChannel(ctx, Req, SDKPaperEngine.OnUserChannelMessage)
}

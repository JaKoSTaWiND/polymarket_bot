package sdk_engines_paper

import (
	"context"

	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	"github.com/gorilla/websocket"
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
	// ! собирает стракт sdk_api_other.GetBalanceReq  и передает его в SDKClient
	Balance, err := SDKPaperEngine.SDKEngine.FromInt(ctx, 10_000)
	if err != nil {
		return 0, err
	}
	return Balance, err // дает 10_000 долларов на счет
}

/*==================================================== WEBSOCKET ====================================================*/

func (e *SDKPaperEngine) ConnectUserChannel(
	ctx context.Context, apiKey, secret, passphrase string,
) (*websocket.Conn, error) {
	req := sdk_api_websocket.UserChannelSubscriptionRequest{
		Type: "user",
	}
	req.Auth.ApiKey = apiKey
	req.Auth.Secret = secret
	req.Auth.Passphrase = passphrase

	return e.SDKEngine.SDKClient.ConnectUserChannel(ctx, req)
}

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

func (SDKPaperEngine *SDKPaperEngine) ReadUserChannel(ctx context.Context, conn *websocket.Conn) error {
	return SDKPaperEngine.SDKClient.ReadUserChannel(ctx, conn, SDKPaperEngine.OnUserChannelMessage)
}

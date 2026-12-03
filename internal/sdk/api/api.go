package sdk_api

import (
	"context"

	sdk_api_other "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/other"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	"github.com/gorilla/websocket"
)

/**========================================================================
 *                           		OTHER
 *========================================================================**/

func (Client *SDKClient) GetBalance(ctx context.Context, WalletAddress string) (string, error) {
	Req := sdk_api_other.GetBalanceReq{WalletAddress: WalletAddress}
	Res, err := sdk_api_other.GetBalance(ctx, Client.Logger, Req, Client.HttpClient)
	return Res.Balance, err
}

/**========================================================================
 *                           		WEBSOCKET
 *========================================================================**/

func (Client *SDKClient) ConnectUserChannel(
	ctx context.Context,
	Req sdk_api_websocket.UserChannelSubscriptionRequest,
	OnMessage func(context.Context, sdk_api_websocket.UserChannelEvent) error,
) error {
	Conn, err := sdk_api_websocket.UserChannelSubscribe(ctx, Client.WSDialer, Req)
	if err != nil {
		return err
	}
	return sdk_api_websocket.ReadUserChannel(ctx, Conn, OnMessage)
}

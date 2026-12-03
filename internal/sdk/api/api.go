package sdk_api

import (
	"context"

	sdk_api_other "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/other"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	"github.com/gorilla/websocket"
)

/*==================================================== OTHER ====================================================*/

func (SDKClient *SDKClient) GetBalance(ctx context.Context, WalletAddress string) (string, error) {
	Req := sdk_api_other.GetBalanceReq{WalletAddress: WalletAddress}
	Res, err := sdk_api_other.GetBalance(ctx, SDKClient.Logger, Req, SDKClient.HttpClient)
	return Res.Balance, err
}

/*==================================================== WEBSOCKET ====================================================*/

func (SDKClient *SDKClient) ConnectUserChannel(
	ctx context.Context,
	ApiKey string,
	Secret string,
	Passphrase string,
) (*websocket.Conn, error) {
	Req := sdk_api_websocket.UserChannelSubscriptionRequest{
		Type: "user",
	}
	Req.Auth.ApiKey = ApiKey
	Req.Auth.Secret = Secret
	Req.Auth.Passphrase = Passphrase

	return sdk_api_websocket.UserChannelSubscribe(ctx, SDKClient.WSDialer, USER_CHANNEL_WS_URL, Req)
}

func (SDKClient *SDKClient) ReadUserChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	OnMessage func(context.Context, sdk_api_websocket.UserChannelEvent) error,
) error {
	return sdk_api_websocket.ReadUserChannel(ctx, Conn, OnMessage)
}

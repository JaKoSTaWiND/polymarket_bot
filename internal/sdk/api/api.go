package sdk_api

import (
	"context"

	sdk_api_markets "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/markets"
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

/*==================================================== MARKETS ====================================================*/

func (SDKClient *SDKClient) GetMarketByID(ctx context.Context, MarketID string) (sdk_api_markets.GetMarketByIDRes, error) {
	Url := GAMMA_URL + "/markets/" + MarketID
	Req := sdk_api_markets.GetMarketByIDReq{
		Url: Url,
		MarketID: MarketID,
	}
	Res, err := sdk_api_markets.GetMarketByID(ctx, SDKClient.Logger, SDKClient.HttpClient, Req)
	if err != nil {
		return sdk_api_markets.GetMarketByIDRes{}, err
	}
	return Res, nil
}

/*==================================================== WEBSOCKET ====================================================*/

func (c *SDKClient) ConnectUserChannel(
	ctx context.Context, Req sdk_api_websocket.UserChannelSubscriptionRequest,
) (*websocket.Conn, error) {
	return sdk_api_websocket.UserChannelSubscribe(ctx, c.WSDialer, USER_CHANNEL_WS_URL, Req)
}

func (SDKClient *SDKClient) ReadUserChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	OnMessage func(context.Context, sdk_api_websocket.UserChannelEvent) error,
) error {
	return sdk_api_websocket.ReadUserChannel(ctx, Conn, OnMessage)
}

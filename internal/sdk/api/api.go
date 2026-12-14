package sdk_api

import (
	"context"

	sdk_api_markets "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/markets"
	sdk_api_other "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/other"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	"github.com/gorilla/websocket"
)

/*==================================================== OTHER ====================================================*/

func (SDKClient *SDKClient) GetBalance(
	ctx context.Context,
	WalletAddress string,
) (string, error) {
	Req := sdk_api_other.GetBalanceReq{WalletAddress: WalletAddress}
	Res, err := sdk_api_other.GetBalance(ctx, SDKClient.Logger, Req, SDKClient.HttpClient)
	return Res.Balance, err
}

/*==================================================== MARKETS ====================================================*/

/*
Errors:
  - [sdk_api_markets.INVALID_REQUEST]
  - [sdk_api_markets.INVALID_STATUS_CODE]
  - [sdk_api_markets.DECODE_ERR]
*/
func (SDKClient *SDKClient) GetMarketByID(
	ctx context.Context,
	Req sdk_api_markets.GetMarketByIDReq,
) (sdk_api_markets.GetMarketByIDRes, error) {
	Url := GAMMA_URL + "/markets/" + Req.MarketID
	Res, err := sdk_api_markets.GetMarketByID(ctx, SDKClient.Logger, SDKClient.HttpClient, Url, Req)
	if err != nil {
		return sdk_api_markets.GetMarketByIDRes{}, err
	}
	return Res, nil
}

/*==================================================== WEBSOCKET ====================================================*/

/*---- USER CHANNEL ----*/

func (SDKClient *SDKClient) ConnectUserChannel(
	ctx context.Context,
	Req sdk_api_websocket.UserChannelSubscriptionRequest,
) (*websocket.Conn, error) {
	return sdk_api_websocket.UserChannelSubscribe(ctx, SDKClient.WSDialer, USER_CHANNEL_WS_URL, Req)
}

func (SDKClient *SDKClient) ReadUserChannel(
	ctx context.Context,
	Conn *websocket.Conn,
) (sdk_api_websocket.UserChannelEvent, error) {
	return sdk_api_websocket.ReadUserChannel(ctx, Conn)
}

/*---- MARKET CHANNEL ----*/

func (SDKClient *SDKClient) ConnectMarketChannel(
	ctx context.Context,
	Req sdk_api_websocket.MarketChannelSubscriptionRequest,
) (*websocket.Conn, error) {
	return sdk_api_websocket.MarketChannelSubscribe(ctx, SDKClient.WSDialer, MARKET_CHANNEL_WS_URL, Req)
}

func (SDKClient *SDKClient) UpdateMarketChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	Req sdk_api_websocket.MarketChannelSubscribtionUpdate,
) error {
	return sdk_api_websocket.MarketChannelUpdate(ctx, Conn, Req)
}

func (SDKClient *SDKClient) ReadMarketChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	OnMessage func(context.Context, []sdk_api_websocket.MarketChannelEvent) error,
) error {
	return sdk_api_websocket.ReadMarketChannel(ctx, Conn, OnMessage)
}

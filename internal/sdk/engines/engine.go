package sdk_engines

import (
	"context"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
)

type SDKEngine struct {
	SDKClient *sdk_api.SDKClient
	pUSDFormatter
}

type SDKEngineI interface {
	/*==================================================== OTHER ====================================================*/

	GetBalance(ctx context.Context, WalletAddress string) (int64, error)

	/*==================================================== WEBSOCKET ====================================================*/

	ConnectUserChannel(ctx context.Context, Req sdk_api_websocket.UserChannelSubscriptionRequest) error
	OnUserChannelMessage(ctx context.Context, Event sdk_api_websocket.UserChannelEvent) error
}

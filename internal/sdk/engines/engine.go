package sdk_engines

import (
	"context"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/entities"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	"github.com/gorilla/websocket"
)

type SDKEngine struct {
	pUSDFormatter
}

type SDKEngineI interface {
	/*==================================================== OTHER ====================================================*/

	GetBalance(ctx context.Context, WalletAddress string) (entities.PUSD, error)

	/*==================================================== MARKETS ====================================================*/

	GetMarketByID(ctx context.Context, MarketID string) (entities.Market, error)

	/*==================================================== WEBSOCKET ====================================================*/

	/*---- USER CHANNEL ----*/

	ConnectUserChannel(ctx context.Context, ApiKey string, Secret string, Passphrase string) (*websocket.Conn, error)
	ReadUserChannel(ctx context.Context, Conn *websocket.Conn) (sdk_api_websocket.UserChannelEvent, error)

	/*---- MARKET CHANNEL ----*/

	ConnectMarketChannel(ctx context.Context, AssetIDS []string, InitialDump bool, CustomFeatureEnabled bool) (*websocket.Conn, error)
	UpdateMarketChannel(ctx context.Context, Conn *websocket.Conn, Operation string, AssetIDS []string, CustomFeatureEnabled bool) error
	ReadMarketChannel(ctx context.Context, Conn *websocket.Conn) error
}

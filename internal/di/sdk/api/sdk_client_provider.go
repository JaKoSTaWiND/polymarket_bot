package di_sdk_api

import (
	"log/slog"
	"net/http"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	"github.com/gorilla/websocket"
	"go.uber.org/fx"
)

func CreateSDKClient(
	Logger *slog.Logger,
	HttpClient *http.Client,
	WSDialer *websocket.Dialer,
) *sdk_api.SDKClient {
	return &sdk_api.SDKClient{
		Logger:     Logger,
		HttpClient: HttpClient,
		WSDialer:   WSDialer,
	}
}

func SDKClientProvider() fx.Option {
	return fx.Provide(CreateSDKClient)
}

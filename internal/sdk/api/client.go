package sdk_api

import (
	"log/slog"
	"net/http"

	"github.com/gorilla/websocket"
)

type SDKClient struct {
	Logger     *slog.Logger
	HttpClient *http.Client
	WSDialer   *websocket.Dialer
}

package sdk_engines_paper

import (
	"log/slog"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
)

type SDKPaperEngine struct {
	Logger *slog.Logger
	SDKEngine sdk_engines.SDKEngine
	SDKClient *sdk_api.SDKClient
}

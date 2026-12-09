package di_sdk_engines

import (
	"log/slog"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	sdk_engines_paper "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines/paper"
	"go.uber.org/fx"
)

func CreateSDKPaperEngine(
	Logger *slog.Logger,
	SDKClient *sdk_api.SDKClient,
) sdk_engines.SDKEngineI {
	return &sdk_engines_paper.SDKPaperEngine{
		Logger: Logger,
		SDKClient: SDKClient,
	}
}

func SDKPaperEngineProvider() fx.Option {
	return fx.Provide(CreateSDKPaperEngine)
}

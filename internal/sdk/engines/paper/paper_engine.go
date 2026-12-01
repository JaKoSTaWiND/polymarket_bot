package sdk_engines_paper

import (
	"log/slog"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
)

type SDKPaperEngine struct {
	Logger *slog.Logger
	sdk_engines.SDKEngine
	*sdk_api.SDKClient // Общий с SDKEngine клиент из DI.
}

// func CreateSDKPaperEngine(SDKClient *sdk_api.SDKClient) *SDKPaperEngine {
// 	return &SDKPaperEngine{
// 		SDKEngine: sdk_engines.SDKEngine{
// 			SDKClient: SDKClient,
// 		},
// 	}
// }

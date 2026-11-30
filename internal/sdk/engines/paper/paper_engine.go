package sdk_engines_paper

import (
	"github.com/JaKoSTaWiND/polymarket_bot/internal"
	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
)

type SDKPaperEngine struct {
	sdk_engines.SDKEngine
	sdk_api.SDKClient
	BootstrapSettings *internal.BootstrapSettings
}

// func CreateSDKPaperEngine(SDKClient *sdk_api.SDKClient) *SDKPaperEngine {
// 	return &SDKPaperEngine{
// 		SDKEngine: sdk_engines.SDKEngine{
// 			SDKClient: SDKClient,
// 		},
// 	}
// }

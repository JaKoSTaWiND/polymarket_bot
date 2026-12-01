package sdk_engines

import (
	"context"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
)

type SDKEngine struct {
	SDKClient *sdk_api.SDKClient
	pUSDFormatter
}

type SDKEngineI interface {
	// Other
	GetBalance(ctx context.Context, WalletAddress string) (int64, error)
}

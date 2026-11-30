package sdk_engines_paper

import (
	"context"
)

func (SDKPaperEngine *SDKPaperEngine) GetBalance(ctx context.Context) (int64, error) {
	// WalletAddress := SDKPaperEngine.BootstrapSettings.PolyWalletAddress

	// BalanceHexStr, err := SDKPaperEngine.SDKClient.GetBalance(ctx, WalletAddress)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось получить баланс от API Polygon")
	// }

	// Balance, err := SDKPaperEngine.SDKEngine.FromHexStr(ctx, BalanceHexStr)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось форматировать баланс из HexStr")
	// }

	// return Balance, nil

	return SDKPaperEngine.SDKEngine.FromInt(ctx, 10_000) // дает 10_000 долларов на счет
}

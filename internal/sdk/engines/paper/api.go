package sdk_engines_paper

import (
	"context"
)

func (SDKPaperEngine *SDKPaperEngine) GetBalance(ctx context.Context, WalletAddress string) (int64, error) {
	// WalletAddress := SDKPaperEngine.BootstrapSettings.PolyWalletAddress // ! передается из актора а не внутри функции

	// BalanceHexStr, err := SDKPaperEngine.SDKClient.GetBalance(ctx, WalletAddress)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось получить баланс от API Polygon")
	// }

	// Balance, err := SDKPaperEngine.SDKEngine.FromHexStr(ctx, BalanceHexStr)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось форматировать баланс из HexStr")
	// }

	// return Balance, nil
	Balance, err := SDKPaperEngine.SDKEngine.FromInt(ctx, 10_000)
	if err != nil {
		SDKPaperEngine.Logger.ErrorContext(
			ctx, "Не удалось получить баланс от SDKPaperEngine",
			"error", err,
		)
		return 0, err
	}
	return Balance, err // дает 10_000 долларов на счет
}

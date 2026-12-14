package actors_budgetactor

import "context"

func (BudgetActor *BudgetActor) GetBotBalance(
	ctx context.Context,
) error {
	WalletAddress := BudgetActor.ApiKeys.PolyWalletAddress
	
	Balance, err := BudgetActor.SDKEngineI.GetBalance(ctx, WalletAddress)
	if err != nil {
		BudgetActor.Logger.ErrorContext(
			ctx, "не удалось получить баланс бота",
		)
		return err
	}
	
	BudgetActor.Logger.DebugContext(
		ctx, "Баланс бота получен",
	)
	
	BudgetActor.Balance = Balance
	
	return nil	
}
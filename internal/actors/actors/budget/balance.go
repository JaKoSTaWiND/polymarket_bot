package actors_budgetactor

import (
	"context"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/actors"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/entities"
)

func (BudgetActor *BudgetActor) IsEnoughBalance(
	Amount entities.PUSD,
) bool {
	if BudgetActor.Balance >= Amount {
		return true
	}
	return false
}

// Хватает ли баланса чтобы зарезервировать для нового Актора
func (BudgetActor *BudgetActor) CanReserve(
	Amount entities.PUSD,
) bool {
	AvailableBalance := BudgetActor.Balance - BudgetActor.ReservedBalance
	if Amount > AvailableBalance {
		return false
	}
	return true
}

func (BudgetActor *BudgetActor) AddToReserve(
	AID actors.AID,
	Amount entities.PUSD,
) {
	BudgetActor.Reserve[AID] = Amount
}

func (BudgetActor *BudgetActor) IsAIDInReserve(
	AID actors.AID,
) bool {
	_, exists := BudgetActor.Reserve[AID]
	return exists
}

/*
Резервирует баланс при старте отслеживания маркета

Errors:
  - [NOT_ENOUGH_BALANCE]
  - [INVALID_AMOUNT]
  - [ACTOR_ALREADY_IN_RESERVE]
  - [INVALID_CONFIG]
*/
func (BudgetActor *BudgetActor) ReserveBalance(
	ctx context.Context,
	AID actors.AID,
	Amount entities.PUSD,
) error {
	switch BudgetActor.Config.ReservationType {
	case "step":
		BudgetActor.ReserveMutex.Lock()
		defer BudgetActor.ReserveMutex.Unlock()

		if Amount < 0 { // Если резер отрицательного числа
			return INVALID_AMOUNT
		}

		if BudgetActor.IsAIDInReserve(AID) { // Проверка если уже Актор с данным AID уже в резерве
			return ACTOR_ALREADY_IN_RESERVE
		}

		if !BudgetActor.CanReserve(Amount) { // Хватает ли места в ReservesBalance для нового резервирования 
			return NOT_ENOUGH_BALANCE
		}
		BudgetActor.AddToReserve(AID, Amount) // Добавление AID в резерв
		BudgetActor.ReservedBalance += Amount // Добавление в ReserveBalance

		return nil
	default:
		return INVALID_CONFIG
	}
}

package actors_budgetactor

import "errors"

var (
	INVALID_CONFIG = errors.New("Не удалось получить поле из конфига, либо конфиг не создан")
	INVALID_AMOUNT = errors.New("Некорректное число, для взаимодействия с балансом")
	NOT_ENOUGH_BALANCE = errors.New("Не достаточно баланса")
	ACTOR_ALREADY_IN_RESERVE = errors.New("Актор с данным AID уже зарезервировал баланс раньше")
)
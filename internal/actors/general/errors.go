package actors_general

import "errors"

var (
	CANNOT_GET_EVENT_FROM_CHAN = errors.New("Не удалось получить ивент из канала")
	CANNOT_SEND_EVENT_TO_CHAN = errors.New("Не удалось отправить ивент в канал")

	GET_BALANCE_ERR = errors.New("Ошибка получения баланса")
)
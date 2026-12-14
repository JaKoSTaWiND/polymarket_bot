package sdk_api_markets

import "errors"

var (
	INVALID_REQUEST     = errors.New("Неверный запрос")
	INVALID_STATUS_CODE = errors.New("Неверный http статус код")
	DECODE_ERR          = errors.New("Ошибка декодирования")
)

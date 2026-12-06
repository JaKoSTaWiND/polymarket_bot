package sdk_api_websocket

import "errors"

var (
	UNKNOWN_EVENT_TYPE_ERR = errors.New("Неизвестный event_type")
	NO_CONN_ERR = errors.New("Отсутсвует соединение с WS")
	UPDATE_SUBSCRIPTION_ERR = errors.New("Не удалось обновить subscription")
)
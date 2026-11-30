package sdk_api_other

import "errors"

var (
	CREATE_POLYGON_REQUEST_ERR      = errors.New("не удалось создать HTTP-запрос Polygon RPC")
	POLYGON_REQUEST_ERR             = errors.New("ошибка выполнения HTTP-запроса Polygon RPC")
	POLYGON_REQUEST_HTTP_STATUS_ERR = errors.New("неожиданный HTTP-статус Polygon RPC")
	JSON_DECODE_ERR                 = errors.New("ошибка декодирования ответа Polygon RPC")
	ETH_CALL_ERR                    = errors.New("Polygon RPC вернул ошибку eth_call")
	JSON_RPC_VERSION_ERR            = errors.New("ожидалась версия JSON-RPC 2.0")
	JSON_RPC_RESPONSE_ERR           = errors.New("ответ Polygon RPC содержит неверный id или пустой result")
)

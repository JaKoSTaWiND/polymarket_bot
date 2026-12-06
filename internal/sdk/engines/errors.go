package sdk_engines

import "errors"

var (
	EXPECTED_TWO_STRINGS_ERR = errors.New("Ожидались две строки")
	PAIR_VALUE_IS_NIL_ERR = errors.New("Элемент пары равен nil")
)
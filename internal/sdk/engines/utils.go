package sdk_engines

import (
	"encoding/json"
)

/*
Errors:
  - [EXPECTED_TWO_STRINGS_ERR]
  - [PAIR_VALUE_IS_NIL_ERR]
*/
func ParseStringPair(Raw string) (string, string, error) {
	var Values []*string
	if err := json.Unmarshal([]byte(Raw), &Values); err != nil {
		return "", "", err
	}
	if len(Values) != 2 {
		return "", "", EXPECTED_TWO_STRINGS_ERR
	}
	if Values[0] == nil || Values[1] == nil {
		return "", "", PAIR_VALUE_IS_NIL_ERR
	}
	return *Values[0], *Values[1], nil
}

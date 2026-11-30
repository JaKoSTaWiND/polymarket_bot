package sdk_engines

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// pUSDFormatter преобразует представления баланса в числовой формат SDK.
type pUSDFormatter struct{}

func (pUSDFormatter *pUSDFormatter) FromInt(ctx context.Context, BalanceInt int) (int64, error) {
	return int64(BalanceInt) * 1_000_000, nil
}

func (*pUSDFormatter) FromHexStr(ctx context.Context, BalanceHexStr string) (int64, error) {
	if strings.HasPrefix(BalanceHexStr, "0x") || strings.HasPrefix(BalanceHexStr, "0X") {
		BalanceHexStr = BalanceHexStr[2:]
	}

	// 63 бита вмещают весь неотрицательный диапазон int64.
	Balance, err := strconv.ParseUint(BalanceHexStr, 16, 63)
	if err != nil {
		return 0, fmt.Errorf("разбор HEX-баланса pUSD: %w", err)
	}
	return int64(Balance), nil
}

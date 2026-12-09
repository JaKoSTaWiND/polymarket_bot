package sdk_engines

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

type pUSDFormatter struct{}

func (pUSDFormatter *pUSDFormatter) FromInt(ctx context.Context, Int int) (int64, error) {
	return int64(Int) * 1_000_000, nil
}

func (pUSDFormatter *pUSDFormatter) FromStr(ctx context.Context, Str string) (int64, error) {
	Whole, Fraction, _ := strings.Cut(Str, ".")
	if Whole == "" || Whole == "+" || Whole == "-" {
		if Fraction == "" {
			return 0, fmt.Errorf("разбор pUSD %q: отсутствуют цифры", Str)
		}
		Whole += "0"
	}

	// Нули после шестого знака сохраняют точное значение в микроединицах.
	Fraction = strings.TrimRight(Fraction, "0")
	if len(Fraction) > 6 {
		return 0, fmt.Errorf("сумма pUSD %q не представима в целых микроединицах", Str)
	}
	Digits := Whole + Fraction + strings.Repeat("0", 6-len(Fraction))
	pUSD, err := strconv.ParseInt(Digits, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("разбор pUSD %q: %w", Str, err)
	}
	return pUSD, nil
}

func (*pUSDFormatter) FromHexStr(ctx context.Context, HexStr string) (int64, error) {
	if strings.HasPrefix(HexStr, "0x") || strings.HasPrefix(HexStr, "0X") {
		HexStr = HexStr[2:]
	}

	pUSD, err := strconv.ParseUint(HexStr, 16, 63)
	if err != nil {
		return 0, fmt.Errorf("разбор HEX-баланса pUSD: %w", err)
	}
	return int64(pUSD), nil
}

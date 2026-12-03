package entities

import "github.com/shopspring/decimal"

type Token struct {
	AssetID string
	Outcome string
	Price   decimal.Decimal
}

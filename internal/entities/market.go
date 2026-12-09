package entities

import "context"

type Market struct {
	MarketID      string
	Question      string
	ConditionID   string
	Slug          string
	EndDate       string //"2023-11-07T05:31:56Z"
	StartDate     string // "2023-11-07T05:31:56Z"
	Fee           string
	Liquidity     string
	Volume        string
	Active        bool
	Closed        bool
	CreatedAt     string // "2026-11-23T15:02:00.989896Z"
	UpdatedAt     string // "2026-11-23T15:02:00.989896Z"

	// ! бля вообще вопрос надо ли мне передавать токены если у меня цены и тд храниться в ордербуке????
	PrimaryToken   Token
	SecondaryToken Token
}

// Возвращает массив AssetID конкретного Market
func (Market *Market) GetAssetIDS(ctx context.Context) []string {
	return []string{
		Market.PrimaryToken.AssetID,
		Market.SecondaryToken.AssetID,
	}
}

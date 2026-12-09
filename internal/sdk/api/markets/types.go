package sdk_api_markets

type GetMarketByIDReq struct {
	MarketID string
}

type GetMarketByIDRes struct {
	MarketID      string
	Question      string
	ConditionID   string
	Slug          string
	EndDate       string //"2023-11-07T05:31:56Z"
	StartDate     string // "2023-11-07T05:31:56Z"
	Fee           string
	Outcomes      string // "[\"Yes\", \"No\"]"
	OutcomePrices string // "[\"0.1525\", \"0.8475\"]"
	Liquidity     string
	Volume        string
	Active        bool
	Closed        bool
	CreatedAt     string // "2026-11-23T15:02:00.989896Z"
	UpdatedAt     string // "2026-11-23T15:02:00.989896Z"
	ClobTokensIds string // "[\"104615288227641223664925298123106338941144556766166776051999421272793374618107\", \"31974660829317869547552665064188378890255329823905672028246249390064124452340\"]"
}

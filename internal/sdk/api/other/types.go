package sdk_api_other

// GetBalance
type GetBalanceReq struct {
	WalletAddress string
}

type GetBalanceRes struct {
	Balance string // шестнадцатеричная форма !!!! | 1 000 000 = 1 pUSD
}

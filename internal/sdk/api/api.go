package sdk_api

import (
	"context"

	sdk_api_other "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/other"
)


func (client *SDKClient) GetBalance(ctx context.Context, WalletAddress string) (string, error) {
	Req := sdk_api_other.GetBalanceReq{WalletAddress: WalletAddress}
	Res, err := sdk_api_other.GetBalance(ctx, client.Logger, Req, client.HttpClient)
	return Res.Balance, err
}

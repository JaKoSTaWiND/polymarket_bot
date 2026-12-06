package sdk_engines_paper

import (
	"context"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/entities"
	sdk_api_markets "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/markets"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	"github.com/gorilla/websocket"
)

/*==================================================== OTHER ====================================================*/

func (SDKPaperEngine *SDKPaperEngine) GetBalance(ctx context.Context, WalletAddress string) (int64, error) {
	// WalletAddress := SDKPaperEngine.BootstrapSettings.PolyWalletAddress // ! передается из актора а не внутри функции

	// BalanceHexStr, err := SDKPaperEngine.SDKClient.GetBalance(ctx, WalletAddress)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось получить баланс от API Polygon")
	// }

	// Balance, err := SDKPaperEngine.SDKEngine.FromHexStr(ctx, BalanceHexStr)
	// if err != nil {
	// 	return 0, fmt.Errorf("Не удалось форматировать баланс из HexStr")
	// }

	// return Balance, nil
	// ! собирает стракт sdk_api_other.GetBalanceReq  и передает его в SDKClient
	Balance, err := SDKPaperEngine.SDKEngine.FromInt(ctx, 10_000)
	if err != nil {
		return 0, err
	}
	return Balance, err // дает 10_000 долларов на счет
}

/*==================================================== MARKET ====================================================*/

func (SDKPaperEngine *SDKPaperEngine) GetMarketByID(ctx context.Context, MarketID string) (entities.Market, error) {
	Req := sdk_api_markets.GetMarketByIDReq{
		MarketID: MarketID,
	}
	RawMarket, err := SDKPaperEngine.SDKClient.GetMarketByID(ctx, Req)
	if err != nil {
		return entities.Market{}, err
	}

	// получение пар токенов
	PrimaryAssetID, SecondaryAssetID, err := sdk_engines.ParseStringPair(RawMarket.ClobTokensIds)
	if err != nil {
		return entities.Market{}, err
	}
	PrimaryOutcome, SecondaryOutcome, err := sdk_engines.ParseStringPair(RawMarket.Outcomes)
	if err != nil {
		return entities.Market{}, err
	}
	PrimaryOutcomePriceStr, SecondaryOutcomePriceStr, err := sdk_engines.ParseStringPair(RawMarket.OutcomePrices)
	if err != nil {
		return entities.Market{}, err
	}

	PrimaryOutcomePrice, err := SDKPaperEngine.SDKEngine.FromStr(ctx, PrimaryOutcomePriceStr)
	if err != nil {
		return entities.Market{}, err
	}
	SecondaryOutcomePrice, err := SDKPaperEngine.SDKEngine.FromStr(ctx, SecondaryOutcomePriceStr)
	if err != nil {
		return entities.Market{}, err
	}

	// сборка токенов
	PrimaryToken := entities.Token{
		AssetID: PrimaryAssetID,
		Outcome: PrimaryOutcome,
		Price:   PrimaryOutcomePrice,
	}
	SecondaryToken := entities.Token{
		AssetID: SecondaryAssetID,
		Outcome: SecondaryOutcome,
		Price:   SecondaryOutcomePrice,
	}

	Market := entities.Market{
		MarketID:       RawMarket.MarketID,
		Question:       RawMarket.Question,
		ConditionID:    RawMarket.ConditionID,
		Slug:           RawMarket.Slug,
		EndDate:        RawMarket.EndDate,
		StartDate:      RawMarket.StartDate,
		Fee:            RawMarket.Fee,
		Liquidity:      RawMarket.Liquidity,
		Volume:         RawMarket.Volume,
		Active:         RawMarket.Active,
		Closed:         RawMarket.Closed,
		CreatedAt:      RawMarket.CreatedAt,
		UpdatedAt:      RawMarket.UpdatedAt,
		PrimaryToken:   PrimaryToken,
		SecondaryToken: SecondaryToken,
	}

	return Market, nil
}

/*==================================================== WEBSOCKET ====================================================*/

func (e *SDKPaperEngine) ConnectUserChannel(
	ctx context.Context, apiKey, secret, passphrase string,
) (*websocket.Conn, error) {
	req := sdk_api_websocket.UserChannelSubscriptionRequest{
		Type: "user",
	}
	req.Auth.ApiKey = apiKey
	req.Auth.Secret = secret
	req.Auth.Passphrase = passphrase

	return e.SDKEngine.SDKClient.ConnectUserChannel(ctx, req)
}

func (SDKPaperEngine *SDKPaperEngine) OnUserChannelMessage(ctx context.Context, Event sdk_api_websocket.UserChannelEvent) error {
	switch Msg := Event.(type) {
	case *sdk_api_websocket.UserChannelOrderEvent:
		SDKPaperEngine.Logger.DebugContext(
			ctx, "Получен Order",
			"order_id", Msg.OrderID,
		)
	case *sdk_api_websocket.UserChannelTradeEvent:
		SDKPaperEngine.Logger.DebugContext(
			ctx, "Получен Trade",
			"trade_id", Msg.TradeID,
		)
	}
	return nil

}

func (SDKPaperEngine *SDKPaperEngine) ReadUserChannel(ctx context.Context, conn *websocket.Conn) error {
	return SDKPaperEngine.SDKClient.ReadUserChannel(ctx, conn, SDKPaperEngine.OnUserChannelMessage)
}

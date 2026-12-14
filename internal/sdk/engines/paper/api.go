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

func (SDKPaperEngine *SDKPaperEngine) GetBalance(ctx context.Context, WalletAddress string) (entities.PUSD, error) {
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

/*
Errors:
  - [sdk_api_markets.INVALID_REQUEST]
  - [sdk_api_markets.INVALID_STATUS_CODE]
  - [sdk_api_markets.DECODE_ERR]
  - [sdk_engines.EXPECTED_TWO_STRINGS_ERR]
  - [sdk_engines.PAIR_VALUE_IS_NIL_ERR]
*/
func (SDKPaperEngine *SDKPaperEngine) GetMarketByID(ctx context.Context, MarketID string) (entities.Market, error) {
	Req := sdk_api_markets.GetMarketByIDReq{
		MarketID: MarketID,
	}
	RawMarket, err := SDKPaperEngine.SDKClient.GetMarketByID(ctx, Req)
	if err != nil {
		SDKPaperEngine.Logger.ErrorContext(
			ctx, "Не удалось получить RawMarket от SDKClient",
		)
		return entities.Market{}, err
	}
	SDKPaperEngine.Logger.DebugContext(
		ctx, "Получен RawMarket",
		"raw_market", RawMarket,
	)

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
	
	SDKPaperEngine.Logger.DebugContext(
		ctx, "Сформирована entities.Market",
		"entity_market", Market,
	)

	return Market, nil
}

/*==================================================== WEBSOCKET ====================================================*/

/*---- USER CHANNEL ----*/

func (SDKPaperEngine *SDKPaperEngine) ConnectUserChannel(
	ctx context.Context, apiKey, secret, passphrase string,
) (*websocket.Conn, error) {
	req := sdk_api_websocket.UserChannelSubscriptionRequest{
		Type: "user",
	}
	req.Auth.ApiKey = apiKey
	req.Auth.Secret = secret
	req.Auth.Passphrase = passphrase

	return SDKPaperEngine.SDKClient.ConnectUserChannel(ctx, req)
}

func (SDKPaperEngine *SDKPaperEngine) ReadUserChannel(ctx context.Context, Conn *websocket.Conn) (sdk_api_websocket.UserChannelEvent, error) {
	return SDKPaperEngine.SDKClient.ReadUserChannel(ctx, Conn)
}

/*---- MARKET CHANNEL----*/

func (SDKPaperEngine *SDKPaperEngine) ConnectMarketChannel(
	ctx context.Context,
	AssetIDS []string,
	InitialDump bool,
	CustomFeatureEnabled bool,
) (*websocket.Conn, error) {
	Req := sdk_api_websocket.MarketChannelSubscriptionRequest{
		AssetIDS:             AssetIDS,
		Type:                 "market",
		InitialDump:          InitialDump,
		Level:                2,
		CustomFeatureEnabled: CustomFeatureEnabled,
	}

	return SDKPaperEngine.SDKClient.ConnectMarketChannel(ctx, Req)
}

func (SDKPaperEngine *SDKPaperEngine) UpdateMarketChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	Operation string,
	AssetIDS []string,
	CustomFeatureEnabled bool,
) error {
	Req := sdk_api_websocket.MarketChannelSubscribtionUpdate{
		Operation:            Operation,
		AssetIDS:             AssetIDS,
		Level:                2,
		CustomFeatureEnabled: CustomFeatureEnabled,
	}

	return SDKPaperEngine.SDKClient.UpdateMarketChannel(ctx, Conn, Req)
}

func (SDKPaperEngine *SDKPaperEngine) OnMarketChannelMessage(
	ctx context.Context,
	Events []sdk_api_websocket.MarketChannelEvent,
) error {
	for _, Event := range Events {
		switch Msg := Event.(type) {
		case *sdk_api_websocket.MarketChannelOrderbookSnapshotEvent:
			SDKPaperEngine.Logger.DebugContext(
				ctx, "Получен снимок стакана",
				"asset_id", Msg.AssetID,
			)
		case *sdk_api_websocket.MarketChannelPriceChangeEvent:
			SDKPaperEngine.Logger.DebugContext(
				ctx, "Получены изменения стакана",
				"condition_id", Msg.ConditionID,
			)
		}
	}
	return nil
}

func (SDKPaperEngine *SDKPaperEngine) ReadMarketChannel(
	ctx context.Context,
	Conn *websocket.Conn,
) error {
	return SDKPaperEngine.SDKClient.ReadMarketChannel(
		ctx, Conn, SDKPaperEngine.OnMarketChannelMessage,
	)
}

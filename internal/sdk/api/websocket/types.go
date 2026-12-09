package sdk_api_websocket

/*==================================================== USER CHANNEL ====================================================*/

type UserChannelSubscriptionRequest struct { // Subscription
	Auth struct {
		ApiKey     string `json:"apiKey"`
		Secret     string `json:"secret"`
		Passphrase string `json:"passphrase"`
	} `json:"auth"`

	Type    string   `json:"type"` //  user
	Markets []string `json:"markets,omitempty"`
}

type UserChannelEvent interface { // Дефолт User Channel Event
	IsUserChannelEvent()
}

type UserChannelEventType struct {
	EventType string `json:"event_type"`
}

type UserChannelOrderEvent struct {
	UserChannelEventType          // event_type
	OrderID              string   `json:"id"`
	Owner                string   `json:"owner"`
	ConditionID          string   `json:"market"`
	AssetID              string   `json:"asset_id"`
	Side                 string   `json:"side"`
	OrderOwner           string   `json:"order_owner"`
	OriginalSize         string   `json:"original_size"`
	SizeMatched          string   `json:"size_matched"`
	Price                string   `json:"price"`
	AssociateTrade       []string `json:"associate_trades"`
	Outcome              string   `json:"outcome"`
	Type                 string   `json:"type"` // PLACEMENT, UPDATE, CANCELLATION
	CreatedAt            string   `json:"created_at"`
	Expiration           string   `json:"expiration"` // For GTD orders
	OrderType            string   `json:"order_type"` // GTC, GTD, FOK
	Status               string   `json:"status"`     // LIVE, MATCHED, CANCELED
	MarketAddress        string   `json:"maker_address"`
	Timestamp            string   `json:"timestamp"`
}

func (UserChannelOrderEvent) IsUserChannelEvent() {}

type UserChannelTradeEvent struct {
	UserChannelEventType        // event_type
	Type                 string `json:"type"` // TRADE
	TradeID              string `json:"id"`
	// ! пока похуй на остальное, щас главное сделать возврат структур исходя из сырых []byte
}

func (UserChannelTradeEvent) IsUserChannelEvent() {}

/*==================================================== MARKET CHANNEL ====================================================*/

type MarketChannelSubscriptionRequest struct {
	AssetIDS             []string `json:"assets_ids"`
	Type                 string   `json:"type"` // market
	InitialDump          bool     `json:"initial_dump"`
	Level                int      `json:"level"`
	CustomFeatureEnabled bool     `json:"custom_feature_enabled"`
}

type MarketChannelSubscribtionUpdate struct {
	Operation            string   `json:"operation"` // subscribe, unsubscribe
	AssetIDS             []string `json:"assets_ids"`
	Level                int      `json:"level"`
	CustomFeatureEnabled bool     `json:"custom_feature_enabled"`
}

type MarketChannelEvent interface { // Дефолт Market Channel Event
	IsMarketChannelEvent()
}

type MarketChannelEventType struct {
	EventType string `json:"event_type"`
}

type OrderBookLevel struct {
	Price string `json:"price"`
	Size  string `json:"size"`
}

type MarketChannelOrderbookSnapshotEvent struct {
	MarketChannelEventType
	ConditionID    string           `json:"market"`
	AssetID        string           `json:"asset_id"`
	Timestamp      string           `json:"timestamp"`
	Hash           string           `json:"hash"`
	Bids           []OrderBookLevel `json:"bids"`
	Asks           []OrderBookLevel `json:"asks"`
	TickSize       string           `json:"tick_size"`
	LastTradePrice string           `json:"last_trade_price"`
}

func (MarketChannelOrderbookSnapshotEvent) IsMarketChannelEvent() {}

type PriceChanges struct {
	AssetID string `json:"asset_id"`
	Price   string `json:"price"`
	Size    string `json:"size"`
	Side    string `json:"side"`
	Hash    string `json:"hash"`
	BestBid string `json:"best_bid"`
	BestAsk string `json:"best_ask"`
}

type MarketChannelPriceChangeEvent struct {
	MarketChannelEventType
	ConditionID string `json:"market"`
	PriceChanges []PriceChanges `json:"price_changes"`
	Timestamp string `json:"timestamp"`
}

func (MarketChannelPriceChangeEvent) IsMarketChannelEvent() {}

// todo: заполнить все ивенты market channel

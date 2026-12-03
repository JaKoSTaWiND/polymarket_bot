package sdk_api_websocket

// USER CHANNEL
type UserChannelSubscriptionRequest struct { // Subscription
	Auth struct {
		ApiKey     string `json:"apiKey"`
		Secret     string `json:"secret"`
		Passphrase string `json:"passphrase"`
	} `json:"auth"`

	Type    string   `json:"type"`
	Markets []string `json:"markets,omitempty"`
}

type UserChannelEvent interface { // Дефолт User Channel Event
	isUserChannelEvent()
}

type UserChannelEventType struct {
	EventType string `json:"event_type"`
}

type UserChannelOrderEvent struct {
	UserChannelEvent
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

func (UserChannelOrderEvent) isUserChannelEvent() {}

type UserChannelTradeEvent struct {
	UserChannelEvent
	UserChannelEventType        // event_type
	Type                 string `json:"type"` // TRADE
	TradeID              string `json:"id"`
	// пока похуй на остальное, щас главное сделать возврат структур исходя из сырых []byte
}

func (UserChannelTradeEvent) isUserChannelEvent() {}

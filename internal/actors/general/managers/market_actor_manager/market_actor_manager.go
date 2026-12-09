package actors_general_market_actor_manager

import (
	actors_market "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/market"
	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
)

type MarketActorManager struct {
	UserChannelEvents chan sdk_api_websocket.UserChannelEvent
	MarketChannelEvents chan sdk_api_websocket.MarketChannelEvent
	MarketActors map[string]*actors_market.MarketActor
}
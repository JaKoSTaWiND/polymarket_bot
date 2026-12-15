package actors_marketmanager

import (
	"time"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/actors"
	actors_messages_marketmanager "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/messages/market_manager"
)

func (MarketManagerActor *MarketManagerActor) ReserveBalance(
	Api *actors.ActorAPI,
	To actors.AID, // кому отправить запрос
	AID actors.AID, // для кого зарезервировать баланс
) error {
	Msg := actors_messages_marketmanager.ReserveBalanceReq{
		AID: AID,
	}

	_, err := Api.Request(
		Api.Ctx,
		To,
		Msg,
		5*time.Second,
	)

	return err
}

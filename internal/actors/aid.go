package actors

type Kind string // Категория Актора

const (
	BudgetActorKind    Kind = "budget_actor"
	MarketManagerActor Kind = "market_manager_actor"
)

type ID string  // Конкретный ID Актора
type AID string // Kind:ID

const KindSeparator = ":"
const ChildSeparator = "/"

func SetAID(Kind Kind, ID ID) AID {
	return AID(string(Kind) + KindSeparator + string(ID)) // Kind:ID
}

func (AID AID) String() string {
	return string(AID)
}

func (aid AID) Child(ActorID AID) AID {
	return AID(string(aid) + ChildSeparator + string(ActorID))
}

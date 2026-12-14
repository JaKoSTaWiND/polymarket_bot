package actors

const AIDSeparator = "/"

type AID string // ActorID

func SetAID(ID string) AID {
	return AID(ID)
}

func (AID AID) String() string {
	return string(AID)
}

func (aid AID) Child(ID string) AID {
	return AID(string(aid) + AIDSeparator + ID)
}
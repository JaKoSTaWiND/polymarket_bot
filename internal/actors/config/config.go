package actors_config

type ActorConfig struct {
	Budget        BudgetConfig        `yaml:"budget"`
	MarketManager MarketManagerConfig `yaml:"market_manager"`
}

type BudgetConfig struct {
	MailboxSize     int    `yaml:"mailbox_size"`
	ReservationType string `yaml:"reservation_type"`
}

type MarketManagerConfig struct {
	MailboxSize        int `yaml:"mailbox_size"`
	MaxTrackingMarkets int `yaml:"max_tracking_markets"`
}

package actors_config

type ActorConfig struct {
	Budget BudgetConfig `yaml:"budget"`
}

type BudgetConfig struct {
	ReservationType string `yaml:"reservation_type"`
}

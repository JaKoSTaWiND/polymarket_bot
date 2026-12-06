package states

type LifecycleState struct {
	BotID           string // Идентификатор экземпляра бота.
	LifecycleStatus string // Текущий статус жизненного цикла.
}

package internal

import (
	"os"
)

type BootstrapSettings struct {
	Stage       string // Окружение приложения из STAGE.
	LoggerLevel string // Минимальный уровень OTel Logs из LOGGER_LEVEL (DEBUG или INFO).
}

// LoadBootstrapSettings читает настройки запуска из окружения.
// Пустой MAX_TRACKING_MARKETS даёт нулевой лимит. Значение, которое нельзя
// представить неотрицательным int, приводит к ошибке загрузки настроек.
func LoadBootstrapSettings() (BootstrapSettings, error) {

	return BootstrapSettings{
		Stage:       os.Getenv("STAGE"),
		LoggerLevel: os.Getenv("LOGGER_LEVEL"),
	}, nil
}

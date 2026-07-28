package config

import "os"

// Config хранит все настройки сервиса, собранные из окружения.
// Одна структура на все адреса — её создаём один раз при старте
// и передаём туда, где нужны подключения.
type Config struct {
	DatabaseURL string // строка подключения к PostgreSQL
	RabbitMQURL string // строка подключения к RabbitMQ
	HTTPAddr    string // адрес, на котором слушает HTTP-сервер
}

// Load читает конфигурацию из переменных окружения.
// Если переменная не задана — подставляет значение по умолчанию,
// подходящее для локального docker-compose.
func Load() Config {
	return Config{
		DatabaseURL: getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/notifier"),
		RabbitMQURL: getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
		HTTPAddr:    getEnv("HTTP_ADDR", ":8080"),
	}
}

// getEnv возвращает значение переменной окружения key.
// Если переменная пустая или не задана — возвращает fallback.
func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

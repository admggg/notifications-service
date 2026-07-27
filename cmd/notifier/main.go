package main

import (
	"context"
	"log"
	"net/http"
	"time"

	_ "notifier/docs" // сгенерированная swag спецификация
	"notifier/internal/broker"
	"notifier/internal/config"
	"notifier/internal/handler"
	"notifier/internal/middleware"
	"notifier/internal/repository"
	"notifier/internal/scheduler"
	"notifier/internal/service"

	"github.com/jackc/pgx/v5/pgxpool"
	httpSwagger "github.com/swaggo/http-swagger/v2"
)

// @title           Notification Service API
// @version         1.0
// @description     Микросервис уведомлений: приём событий заказов, хранение в PostgreSQL и доставка через RabbitMQ.
// @host            localhost:8080
// @BasePath        /
func main() {
	// 1. Читаем конфигурацию из окружения (или дефолты под docker-compose).
	cfg := config.Load()

	// 2. context.Context — механизм отмены/таймаутов в Go.
	//    Здесь ограничиваем подключение к БД пятью секундами:
	//    если за 5с не соединились — бросаем попытку, а не висим вечно.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel() // освободить ресурсы контекста, когда main закончит эту область

	// 3. Создаём пул соединений к Postgres по строке из конфига.
	//    pgxpool.New не открывает соединение сразу — он готовит пул.
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		// log.Fatalf печатает сообщение и завершает программу с кодом 1.
		log.Fatalf("не удалось создать пул соединений: %v", err)
	}
	// defer выполнится при выходе из main — аккуратно закроем пул.
	defer pool.Close()

	// 4. Ping реально ходит в базу и проверяет, что она отвечает.
	//    Вот тут впервые открывается настоящее соединение.
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("база не отвечает: %v", err)
	}

	log.Println("подключение к PostgreSQL успешно")

	// Подключаемся к RabbitMQ с повторами (экспоненциальная задержка) и объявляем топологию.
	conn, err := broker.ConnectWithRetry(cfg.RabbitMQURL, 6)
	if err != nil {
		log.Fatalf("не удалось подключиться к RabbitMQ: %v", err)
	}
	defer conn.Close()

	if err := broker.SetupTopology(conn); err != nil {
		log.Fatalf("не удалось объявить топологию: %v", err)
	}
	log.Println("топология RabbitMQ готова")

	// Собираем слои снизу вверх: repository → publisher → service → handler.
	repo := repository.NewEventRepository(pool)

	publisher, err := broker.NewPublisher(conn)
	if err != nil {
		log.Fatalf("не удалось создать publisher: %v", err)
	}

	svc := service.NewService(repo, publisher)
	h := handler.NewHandler(svc)

	// Запускаем consumer. Контекст — фоновый (живёт всё время работы сервиса),
	// а не 5-секундный ctx, который мы использовали для подключения к БД.
	consumer, err := broker.NewConsumer(conn, svc)
	if err != nil {
		log.Fatalf("не удалось создать consumer: %v", err)
	}
	if err := consumer.Start(context.Background()); err != nil {
		log.Fatalf("не удалось запустить consumer: %v", err)
	}
	log.Println("consumer запущен, слушает notifications.queue")

	// Запускаем планировщик: раз в 30 секунд публикует pending-события.
	sched := scheduler.New(svc, 30*time.Second)
	sched.Start(context.Background())
	log.Println("планировщик запущен (интервал 30с)")

	// Роутинг. В net/http (Go 1.22+) можно указывать метод прямо в шаблоне.
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/events", h.CreateEvent)
	mux.HandleFunc("GET /api/events", h.ListEvents)
	mux.HandleFunc("GET /api/events/{event_id}", h.GetEvent)
	mux.HandleFunc("POST /api/admin/retry-pending", h.RetryPending)

	// Swagger UI: http://localhost:8080/swagger/index.html
	mux.Handle("GET /swagger/", httpSwagger.WrapHandler)

	// Оборачиваем весь роутер middleware'ом — все роуты получают correlation_id и лог.
	wrapped := middleware.CorrelationID(mux)

	log.Printf("HTTP-сервер слушает %s", cfg.HTTPAddr)
	if err := http.ListenAndServe(cfg.HTTPAddr, wrapped); err != nil {
		log.Fatalf("ошибка HTTP-сервера: %v", err)
	}
}

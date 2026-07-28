package broker

import (
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Имена объектов топологии. Держим их константами, чтобы producer и consumer
// ссылались на одни и те же строки и нельзя было опечататься.
const (
	OrdersExchange     = "orders.exchange"      // основной exchange
	NotificationsQueue = "notifications.queue"  // основная очередь
	DeadLetterExchange = "notifications.dlx"     // exchange для «мёртвых» писем
	DeadLetterQueue    = "notifications.dlq"     // очередь-отстойник
	RoutingKey         = "notification"          // ключ маршрутизации
)

// Connect открывает соединение с RabbitMQ по строке amqp://...
func Connect(url string) (*amqp.Connection, error) {
	return amqp.Dial(url)
}

// ConnectWithRetry повторяет попытки подключения с экспоненциальной задержкой.
// Задержка удваивается после каждой неудачи (1с, 2с, 4с, ...) но не превышает maxDelay.
// Делает до maxAttempts попыток; при исчерпании возвращает последнюю ошибку.
func ConnectWithRetry(url string, maxAttempts int) (*amqp.Connection, error) {
	const (
		initialDelay = 1 * time.Second
		maxDelay     = 30 * time.Second
	)

	delay := initialDelay
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		conn, err := amqp.Dial(url)
		if err == nil {
			return conn, nil // удалось — возвращаем соединение
		}
		lastErr = err

		// Последняя попытка провалилась — не ждём зря, выходим.
		if attempt == maxAttempts {
			break
		}

		log.Printf("не удалось подключиться к RabbitMQ (попытка %d/%d): %v; повтор через %s",
			attempt, maxAttempts, err, delay)
		time.Sleep(delay)

		// Удваиваем задержку, но не выше потолка.
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
		}
	}

	return nil, lastErr
}

// SetupTopology объявляет все exchange, очереди и binding'и.
// Идемпотентно: можно вызывать при каждом старте.
func SetupTopology(conn *amqp.Connection) error {
	// Канал (channel) — «сессия» поверх соединения, через него идут все операции.
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	// 1. Основной exchange, тип direct (точное совпадение routing key).
	if err := ch.ExchangeDeclare(
		OrdersExchange, // имя
		"direct",       // тип
		true,           // durable: переживёт перезапуск брокера
		false,          // autoDelete: не удалять, когда никто не подключён
		false,          // internal: не «внутренний» (в него можно публиковать снаружи)
		false,          // noWait: ждём подтверждения от брокера
		nil,            // доп. аргументы
	); err != nil {
		return err
	}

	// 2. Dead Letter Exchange — тот самый «запасной выход» для сбойных писем.
	if err := ch.ExchangeDeclare(
		DeadLetterExchange, "direct", true, false, false, false, nil,
	); err != nil {
		return err
	}

	// 3. Основная очередь. В аргументах указываем, куда «дедлетить» отклонённые письма.
	if _, err := ch.QueueDeclare(
		NotificationsQueue, // имя
		true,               // durable
		false,              // autoDelete
		false,              // exclusive: не эксклюзивная (доступна любому соединению)
		false,              // noWait
		amqp.Table{ // доп. аргументы очереди
			"x-dead-letter-exchange": DeadLetterExchange,
		},
	); err != nil {
		return err
	}

	// 4. Привязываем основную очередь к основному exchange по routing key.
	if err := ch.QueueBind(
		NotificationsQueue, // очередь
		RoutingKey,         // routing key
		OrdersExchange,     // exchange
		false,              // noWait
		nil,
	); err != nil {
		return err
	}

	// 5. Очередь-отстойник (DLQ) — обычная очередь, без спец. аргументов.
	if _, err := ch.QueueDeclare(
		DeadLetterQueue, true, false, false, false, nil,
	); err != nil {
		return err
	}

	// 6. Привязываем DLQ к dead-letter exchange (тем же routing key).
	if err := ch.QueueBind(
		DeadLetterQueue, RoutingKey, DeadLetterExchange, false, nil,
	); err != nil {
		return err
	}

	return nil
}

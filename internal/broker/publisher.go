package broker

import (
	"context"
	"encoding/json"

	"notifier/internal/domain"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Publisher публикует события в orders.exchange.
type Publisher struct {
	ch *amqp.Channel
}

// NewPublisher открывает канал поверх соединения и возвращает готовый Publisher.
func NewPublisher(conn *amqp.Connection) (*Publisher, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	return &Publisher{ch: ch}, nil
}

// Publish сериализует событие в JSON и отправляет его в основной exchange
// персистентным сообщением (переживёт перезапуск брокера).
func (p *Publisher) Publish(ctx context.Context, e domain.Event) error {
	// 1. Превращаем структуру в JSON-байты.
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}

	// 2. Публикуем в orders.exchange с нашим routing key.
	return p.ch.PublishWithContext(
		ctx,
		OrdersExchange, // exchange
		RoutingKey,     // routing key
		false,          // mandatory: не требовать, чтобы письмо точно попало в очередь
		false,          // immediate: устаревший флаг, всегда false
		amqp.Publishing{
			ContentType:   "application/json",
			DeliveryMode:  amqp.Persistent, // = 2, сохранить на диск
			MessageId:     e.EventID,       // id сообщения = id события
			CorrelationId: e.CorrelationID, // для сквозного логирования
			Body:          body,
		},
	)
}

package broker

import (
	"context"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

// MessageHandler — контракт обработки одного сообщения.
// Интерфейс объявлен здесь (у consumer'а); реализует его service.Service.
// nil от Handle → сообщение подтверждается (Ack);
// ошибка → отклоняется без возврата в очередь (Nack → DLQ).
type MessageHandler interface {
	HandleNotification(ctx context.Context, body []byte) error
}

// Consumer слушает notifications.queue и передаёт сообщения обработчику.
type Consumer struct {
	ch      *amqp.Channel
	handler MessageHandler
}

// NewConsumer открывает канал и готовит потребителя.
func NewConsumer(conn *amqp.Connection, handler MessageHandler) (*Consumer, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	// Qos(1): брокер выдаёт не больше одного неподтверждённого сообщения за раз —
	// обрабатываем по одному, не хватая всю очередь разом.
	if err := ch.Qos(1, 0, false); err != nil {
		return nil, err
	}
	return &Consumer{ch: ch, handler: handler}, nil
}

// Start подписывается на очередь и запускает обработку в отдельной горутине.
func (c *Consumer) Start(ctx context.Context) error {
	deliveries, err := c.ch.Consume(
		NotificationsQueue, // очередь
		"",                 // consumer tag (пусто = сгенерируется)
		false,              // autoAck: FALSE — подтверждаем вручную
		false,              // exclusive
		false,              // noLocal (не поддерживается, всегда false)
		false,              // noWait
		nil,                // args
	)
	if err != nil {
		return err
	}

	go func() {
		// Диапазон по каналу: цикл идёт, пока приходят сообщения.
		for d := range deliveries {
			if err := c.handler.HandleNotification(ctx, d.Body); err != nil {
				// Ошибка обработки → Nack без возврата в очередь → DLQ.
				if nackErr := d.Nack(false, false); nackErr != nil {
					log.Printf("не удалось выполнить Nack (сообщение может прийти повторно): %v; исходная ошибка обработки: %v", nackErr, err)
				} else {
					log.Printf("сообщение отклонено (Nack → DLQ): %v", err)
				}
			} else {
				// Успех → подтверждаем. Если Ack не дошёл, брокер доставит сообщение
				// повторно — обработка идемпотентна (см. HandleNotification), поэтому
				// повтор безопасен, но факт всё равно логируем.
				if ackErr := d.Ack(false); ackErr != nil {
					log.Printf("не удалось выполнить Ack (возможна повторная доставка): %v", ackErr)
				}
			}
		}
	}()

	return nil
}

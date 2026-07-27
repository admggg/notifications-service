package scheduler

import (
	"context"
	"log"
	"time"
)

// Processor — то, что планировщик умеет запускать по расписанию.
// Интерфейс объявлен здесь, у потребителя; реализует его service.Service.
type Processor interface {
	ProcessPending(ctx context.Context) (int, error)
}

// Scheduler периодически запускает обработку pending-событий.
type Scheduler struct {
	processor Processor
	interval  time.Duration
}

// New создаёт планировщик с заданным интервалом.
func New(processor Processor, interval time.Duration) *Scheduler {
	return &Scheduler{processor: processor, interval: interval}
}

// Start запускает фоновый цикл. Останавливается, когда отменяется ctx.
func (s *Scheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(s.interval)

	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				// Контекст отменён — выходим из цикла.
				return
			case <-ticker.C:
				// Пришёл тик — обрабатываем пачку pending.
				count, err := s.processor.ProcessPending(ctx)
				if err != nil {
					log.Printf("планировщик: ошибка обработки pending: %v", err)
					continue
				}
				if count > 0 {
					log.Printf("планировщик: опубликовано %d pending-событий", count)
				}
			}
		}
	}()
}

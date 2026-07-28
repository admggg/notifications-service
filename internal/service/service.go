package service

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math/rand"
	"time"

	"notifier/internal/domain"
	"notifier/internal/middleware"
	"notifier/internal/repository"

	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// maxRetries — сколько раз пытаемся обработать событие перед пометкой failed.
const maxRetries = 3

// ErrEventNotFound возвращается, когда событие не существует
// или принадлежит другому пользователю. Handler превращает её в 404.
var ErrEventNotFound = errors.New("event not found")

// EventPublisher — контракт публикации события в брокер.
// Интерфейс объявлен ЗДЕСЬ, у потребителя (service), а не в пакете broker.
// Благодаря этому service не зависит от конкретной реализации RabbitMQ,
// и её легко подменить в тестах.
type EventPublisher interface {
	Publish(ctx context.Context, e domain.Event) error
}

// Service содержит бизнес-логику: связывает хранилище и брокер.
type Service struct {
	repo     *repository.EventRepository
	pub      EventPublisher
	validate *validator.Validate
}

// NewService собирает сервис из его зависимостей.
func NewService(repo *repository.EventRepository, pub EventPublisher) *Service {
	return &Service{
		repo:     repo,
		pub:      pub,
		validate: validator.New(),
	}
}

// CreateEventInput — входные данные для создания события (тело запроса).
// Теги validate описывают правила проверки.
type CreateEventInput struct {
	UserID    string          `json:"user_id" validate:"required"`
	OrderID   string          `json:"order_id" validate:"required"`
	EventType string          `json:"event_type" validate:"required,oneof=created paid shipped"`
	Payload   json.RawMessage `json:"payload" validate:"-" swaggertype:"object"`
}

// CreateEvent проверяет вход, создаёт событие со статусом pending и сохраняет его.
// Возвращает готовое событие (с заполненным EventID) или ошибку валидации/БД.
func (s *Service) CreateEvent(ctx context.Context, in CreateEventInput) (domain.Event, error) {
	// 1. Проверяем все правила из тегов разом.
	if err := s.validate.Struct(in); err != nil {
		return domain.Event{}, err
	}

	// 2. Если payload пустой — подставляем пустой JSON-объект.
	payload := in.Payload
	if len(payload) == 0 {
		payload = json.RawMessage("{}")
	}

	// 3. Берём correlation_id из контекста запроса (его положил middleware).
	//    Если его нет (например, вызов не из HTTP) — генерируем новый.
	correlationID := middleware.CorrelationIDFromContext(ctx)
	if correlationID == "" {
		correlationID = uuid.New().String()
	}

	// 4. Собираем доменное событие. Служебные поля проставляем сами.
	e := domain.Event{
		EventID:       uuid.New().String(),
		UserID:        in.UserID,
		OrderID:       in.OrderID,
		EventType:     domain.EventType(in.EventType),
		Payload:       payload,
		Status:        domain.StatusPending,
		RetryCount:    0,
		CorrelationID: correlationID,
	}

	// 5. Сохраняем в БД.
	if err := s.repo.Create(ctx, e); err != nil {
		return domain.Event{}, err
	}

	return e, nil
}

// ListEventsInput — параметры выборки списка событий.
type ListEventsInput struct {
	UserID    string
	EventType string
	Status    string
	Page      int
	Limit     int
}

// ListEvents возвращает страницу событий пользователя с учётом фильтров.
// Нормализует page/limit к разумным значениям.
func (s *Service) ListEvents(ctx context.Context, in ListEventsInput) ([]domain.Event, error) {
	// Нормализация пагинации: защищаемся от нуля/отрицательных/слишком больших значений.
	if in.Page < 1 {
		in.Page = 1
	}
	if in.Limit < 1 {
		in.Limit = 20
	}
	if in.Limit > 100 {
		in.Limit = 100
	}
	offset := (in.Page - 1) * in.Limit

	return s.repo.List(ctx, repository.ListFilter{
		UserID:    in.UserID,
		EventType: in.EventType,
		Status:    in.Status,
		Limit:     in.Limit,
		Offset:    offset,
	})
}

// ProcessPending забирает пачку pending-событий и публикует их в брокер.
// Статус здесь НЕ меняем: его выставит consumer после обработки
// (sent при успехе, failed после 3 неудач). Пока событие pending,
// оно будет переопубликовано следующим тиком — так работает повтор.
// Возвращает число опубликованных событий.
func (s *Service) ProcessPending(ctx context.Context) (int, error) {
	events, err := s.repo.ListPending(ctx, 10)
	if err != nil {
		return 0, err
	}

	published := 0
	for _, e := range events {
		if err := s.pub.Publish(ctx, e); err != nil {
			// Не смогли опубликовать одно — прекращаем пачку и сообщаем наверх.
			return published, err
		}
		published++
	}
	return published, nil
}

// HandleNotification обрабатывает одно сообщение из очереди.
// Возвращает nil при успехе (consumer сделает Ack) или ошибку при сбое
// (consumer сделает Nack → сообщение уйдёт в DLQ).
func (s *Service) HandleNotification(ctx context.Context, body []byte) error {
	// Разбираем тело сообщения обратно в событие.
	var e domain.Event
	if err := json.Unmarshal(body, &e); err != nil {
		// Битое сообщение обработать нельзя — отклоняем в DLQ.
		return err
	}

	// Идемпотентность: сообщение могло прийти повторно (например, Ack не дошёл
	// после того, как БД уже обновилась). Сверяемся с АКТУАЛЬНЫМ статусом в БД —
	// он источник истины, а не тело сообщения, сериализованное при публикации.
	current, err := s.repo.GetByID(ctx, e.EventID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// События нет в БД — обрабатывать нечего, в DLQ отправлять смысла нет.
			log.Printf("[correlation_id=%s] событие %s не найдено в БД, пропускаем",
				e.CorrelationID, e.EventID)
			return nil
		}
		return err
	}
	if current.Status == domain.StatusSent || current.Status == domain.StatusFailed {
		// Уже в терминальном статусе — это повторная доставка. Ничего не пересчитываем,
		// просто подтверждаем (возврат nil → consumer сделает Ack).
		log.Printf("[correlation_id=%s] событие %s уже обработано (статус %s), пропускаем",
			e.CorrelationID, e.EventID, current.Status)
		return nil
	}

	// Имитация отправки уведомления.
	time.Sleep(100 * time.Millisecond)

	// Симуляция сбоя с вероятностью 10%.
	if rand.Float64() < 0.1 {
		retryCount, incErr := s.repo.IncrementRetry(ctx, e.EventID)
		if incErr != nil {
			return incErr
		}
		if retryCount >= maxRetries {
			if err := s.repo.MarkFailed(ctx, e.EventID, "превышено число попыток обработки"); err != nil {
				return err
			}
			log.Printf("[correlation_id=%s] событие %s помечено failed после %d попыток",
				e.CorrelationID, e.EventID, retryCount)
		} else {
			log.Printf("[correlation_id=%s] сбой обработки события %s, попытка %d",
				e.CorrelationID, e.EventID, retryCount)
		}
		return errors.New("симуляция сбоя обработки")
	}

	// Успех: обновляем статус на sent и только потом подтвердим сообщение.
	if err := s.repo.MarkSent(ctx, e.EventID); err != nil {
		return err
	}
	log.Printf("[correlation_id=%s] событие %s отправлено", e.CorrelationID, e.EventID)
	return nil
}

// GetEvent возвращает событие по id, если оно принадлежит указанному пользователю.
// Если события нет или оно чужое — возвращает ErrEventNotFound.
func (s *Service) GetEvent(ctx context.Context, eventID, userID string) (domain.Event, error) {
	e, err := s.repo.GetByID(ctx, eventID)
	if err != nil {
		// pgx.ErrNoRows означает "строки нет" — превращаем в наш сигнал 404.
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Event{}, ErrEventNotFound
		}
		// Любая другая ошибка — это сбой (обработается как 500).
		return domain.Event{}, err
	}

	// Событие есть, но принадлежит другому пользователю — тоже 404,
	// чтобы не раскрывать факт его существования.
	if e.UserID != userID {
		return domain.Event{}, ErrEventNotFound
	}

	return e, nil
}

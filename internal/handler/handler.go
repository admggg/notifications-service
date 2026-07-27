package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"notifier/internal/service"

	"github.com/go-playground/validator/v10"
)

// Handler держит зависимость на слой бизнес-логики.
type Handler struct {
	svc *service.Service
}

// NewHandler собирает HTTP-обработчики вокруг сервиса.
func NewHandler(svc *service.Service) *Handler {
	return &Handler{svc: svc}
}

// errorBody — стандартный формат ошибки из ТЗ:
// {"error": {"code": "...", "message": "...", "fields": {...}}}
type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Fields  map[string]string `json:"fields,omitempty"`
}

// writeJSON кодирует v в JSON и пишет ответ с заданным статусом.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError отправляет ошибку в стандартном формате.
func writeError(w http.ResponseWriter, status int, code, message string, fields map[string]string) {
	writeJSON(w, status, errorBody{
		Error: errorDetail{Code: code, Message: message, Fields: fields},
	})
}

// CreateEvent обрабатывает POST /api/events.
//
// @Summary      Создать событие заказа
// @Description  Регистрирует событие со статусом pending и ставит его в очередь на доставку.
// @Tags         events
// @Accept       json
// @Produce      json
// @Param        input  body      service.CreateEventInput  true  "Данные события"
// @Success      201    {object}  map[string]string  "event_id и status"
// @Failure      400    {object}  handler.errorBody
// @Failure      500    {object}  handler.errorBody
// @Router       /api/events [post]
func (h *Handler) CreateEvent(w http.ResponseWriter, r *http.Request) {
	// 1. Разбираем тело запроса в структуру входа.
	var in service.CreateEventInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "тело запроса не является корректным JSON", nil)
		return
	}

	// 2. Отдаём в бизнес-логику.
	event, err := h.svc.CreateEvent(r.Context(), in)
	if err != nil {
		// 2а. Ошибка валидации? Тогда 400 со списком проблемных полей.
		var verrs validator.ValidationErrors
		if errors.As(err, &verrs) {
			fields := make(map[string]string)
			for _, fe := range verrs {
				fields[fe.Field()] = fe.Tag()
			}
			writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "ошибка валидации полей", fields)
			return
		}
		// 2б. Иначе — внутренняя ошибка.
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "внутренняя ошибка сервера", nil)
		return
	}

	// 3. Успех: отдаём event_id и статус queued.
	writeJSON(w, http.StatusCreated, map[string]string{
		"event_id": event.EventID,
		"status":   "queued",
	})
}

// eventListItem — облегчённое представление события для списка.
type eventListItem struct {
	EventID   string    `json:"event_id"`
	OrderID   string    `json:"order_id"`
	EventType string    `json:"event_type"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// listResponse — тело ответа со списком и данными пагинации.
type listResponse struct {
	Page  int             `json:"page"`
	Limit int             `json:"limit"`
	Items []eventListItem `json:"items"`
}

// ListEvents обрабатывает GET /api/events?user_id=...&event_type=...&status=...&page=1&limit=20
//
// @Summary      Список событий пользователя
// @Description  Возвращает пагинированный список событий с опциональными фильтрами.
// @Tags         events
// @Produce      json
// @Param        user_id     query     string  true   "ID пользователя"
// @Param        event_type  query     string  false  "Фильтр по типу (created|paid|shipped)"
// @Param        status      query     string  false  "Фильтр по статусу (pending|sent|failed)"
// @Param        page        query     int     false  "Номер страницы (по умолчанию 1)"
// @Param        limit       query     int     false  "Размер страницы (по умолчанию 20)"
// @Success      200         {object}  handler.listResponse
// @Failure      400         {object}  handler.errorBody
// @Router       /api/events [get]
func (h *Handler) ListEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	userID := q.Get("user_id")
	if userID == "" {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "требуется параметр user_id", nil)
		return
	}

	// page/limit могут отсутствовать или быть кривыми — Atoi вернёт 0,
	// а нормализацию сделает сервис.
	page, _ := strconv.Atoi(q.Get("page"))
	limit, _ := strconv.Atoi(q.Get("limit"))

	events, err := h.svc.ListEvents(r.Context(), service.ListEventsInput{
		UserID:    userID,
		EventType: q.Get("event_type"),
		Status:    q.Get("status"),
		Page:      page,
		Limit:     limit,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "внутренняя ошибка сервера", nil)
		return
	}

	// Превращаем доменные события в облегчённые элементы списка.
	items := make([]eventListItem, 0, len(events))
	for _, e := range events {
		items = append(items, eventListItem{
			EventID:   e.EventID,
			OrderID:   e.OrderID,
			EventType: string(e.EventType),
			Status:    string(e.Status),
			CreatedAt: e.CreatedAt,
		})
	}

	// Сервис нормализует page/limit у себя, но наружу их не отдаёт,
	// поэтому для эха в ответе повторяем те же дефолты.
	if page < 1 {
		page = 1
	}
	if limit < 1 {
		limit = 20
	}
	writeJSON(w, http.StatusOK, listResponse{Page: page, Limit: limit, Items: items})
}

// RetryPending обрабатывает POST /api/admin/retry-pending — ручной запуск
// публикации pending-событий вне расписания (для отладки).
//
// @Summary      Принудительно обработать pending-события
// @Description  Ручной триггер публикации pending-событий вне расписания.
// @Tags         admin
// @Produce      json
// @Success      200  {object}  map[string]int  "количество опубликованных"
// @Failure      500  {object}  handler.errorBody
// @Router       /api/admin/retry-pending [post]
func (h *Handler) RetryPending(w http.ResponseWriter, r *http.Request) {
	count, err := h.svc.ProcessPending(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "внутренняя ошибка сервера", nil)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"published": count})
}

// GetEvent обрабатывает GET /api/events/{event_id}.
//
// @Summary      Детали события
// @Description  Возвращает все поля события. 404, если событие не найдено или принадлежит другому пользователю.
// @Tags         events
// @Produce      json
// @Param        event_id  path      string  true  "ID события"
// @Param        user_id   query     string  true  "ID пользователя"
// @Success      200       {object}  domain.Event
// @Failure      400       {object}  handler.errorBody
// @Failure      404       {object}  handler.errorBody
// @Router       /api/events/{event_id} [get]
func (h *Handler) GetEvent(w http.ResponseWriter, r *http.Request) {
	// event_id берём из пути, user_id — из query-параметра (?user_id=...).
	eventID := r.PathValue("event_id")
	userID := r.URL.Query().Get("user_id")

	if userID == "" {
		writeError(w, http.StatusBadRequest, "VALIDATION_ERROR", "требуется параметр user_id", nil)
		return
	}

	event, err := h.svc.GetEvent(r.Context(), eventID, userID)
	if err != nil {
		if errors.Is(err, service.ErrEventNotFound) {
			writeError(w, http.StatusNotFound, "NOT_FOUND", "событие не найдено", nil)
			return
		}
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "внутренняя ошибка сервера", nil)
		return
	}

	writeJSON(w, http.StatusOK, event)
}

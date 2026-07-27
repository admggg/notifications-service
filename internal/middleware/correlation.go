package middleware

import (
	"context"
	"log"
	"net/http"

	"github.com/google/uuid"
)

// ctxKey — приватный тип ключа контекста, чтобы не пересечься с чужими ключами.
type ctxKey string

const correlationIDKey ctxKey = "correlation_id"

// correlationHeader — заголовок, через который принимаем/возвращаем correlation_id.
const correlationHeader = "X-Correlation-ID"

// CorrelationID — middleware: читает correlation_id из заголовка (или генерирует),
// кладёт в контекст запроса, логирует запрос и возвращает id в заголовке ответа.
func CorrelationID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cid := r.Header.Get(correlationHeader)
		if cid == "" {
			cid = uuid.New().String()
		}

		// Кладём id в контекст — дальше его достанут handler и service.
		ctx := context.WithValue(r.Context(), correlationIDKey, cid)

		// Возвращаем id клиенту и логируем запрос.
		w.Header().Set(correlationHeader, cid)
		log.Printf("[correlation_id=%s] %s %s", cid, r.Method, r.URL.Path)

		// Передаём управление следующему обработчику с обновлённым контекстом.
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// CorrelationIDFromContext достаёт correlation_id из контекста.
// Возвращает пустую строку, если его там нет.
func CorrelationIDFromContext(ctx context.Context) string {
	cid, _ := ctx.Value(correlationIDKey).(string)
	return cid
}

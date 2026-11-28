package bookoverflow

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/internal/registry"
	"github.com/segmentio/kafka-go"
)

//go:embed schema/dont_forget_message.avsc
var suggestionSchema string

const publishTimeout = 30 * time.Second

// MessageWriter writes Kafka messages. A *kafka.Writer satisfies it.
type MessageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	io.Closer
}

// Config says where BookOverflow publishes and where it asks for books.
type Config struct {
	Brokers         []string
	Topic           string
	Registry        *registry.Client
	ClassicBooksURL string
	// WrapWriter, when set, wraps the writer. A test uses it to add Deployagram's writer.
	WrapWriter func(*kafka.Writer) MessageWriter
}

// App is BookOverflow: an HTTP handler that publishes each suggestion.
type App struct {
	cfg      Config
	writer   MessageWriter
	schemaID int
}

// New connects the writer and registers the suggestion schema for the topic's value.
func New(cfg Config) (*App, error) {
	raw := &kafka.Writer{Addr: kafka.TCP(cfg.Brokers...), Topic: cfg.Topic, RequiredAcks: kafka.RequireAll}
	var writer MessageWriter = raw
	if cfg.WrapWriter != nil {
		writer = cfg.WrapWriter(raw)
	}
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	id, err := cfg.Registry.Register(ctx, cfg.Topic+"-value", suggestionSchema)
	if err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("register schema: %w", err)
	}
	return &App{cfg: cfg, writer: writer, schemaID: id}, nil
}

// Close stops the writer.
func (a *App) Close() {
	_ = a.writer.Close()
}

// Handler serves GET /BookOverflow/suggestion?email=...
func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/BookOverflow/suggestion", a.handleSuggestion)
	return mux
}

func (a *App) handleSuggestion(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"message": "Method not allowed"})
		return
	}
	email := r.URL.Query().Get("email")
	if email == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"message": "The email parameter is required"})
		return
	}
	book, err := fetchRandomBook(r.Context(), a.cfg.ClassicBooksURL)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"message": err.Error()})
		return
	}
	if err := a.publish(r.Context(), NewSuggestionMessage(email, book)); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"message": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, book)
}

// publish encodes the message with the registered schema and waits for the broker to acknowledge it.
func (a *App) publish(ctx context.Context, message SuggestionMessage) error {
	value, err := a.cfg.Registry.Encode(ctx, a.schemaID, message)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	return a.writer.WriteMessages(ctx, kafka.Message{Value: value})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, _ := json.Marshal(body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

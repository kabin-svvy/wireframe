package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	kafka "github.com/segmentio/kafka-go"
)

var (
	ordersTopic string
	notifsTopic string
	brokers     []string
	replyTopic  string
	replyChans  sync.Map
)

type Order struct {
	OrderID   string  `json:"orderId"`
	UserID    string  `json:"userId"`
	Amount    float64 `json:"amount"`
	CreatedAt string  `json:"createdAt"`
}

func newWriter(topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		BatchTimeout: 10 * time.Millisecond,
	}
}

func publish(topic, corrID, replyTopic string, v any) error {
	w := newWriter(topic)
	defer w.Close()
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return w.WriteMessages(ctx, kafka.Message{
		Value: b,
		Headers: []kafka.Header{
			{Key: "correlationId", Value: []byte(corrID)},
			{Key: "reply-to", Value: []byte(replyTopic)},
		}})
}

func createOrderHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var o Order
	if err := json.NewDecoder(r.Body).Decode(&o); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(err.Error()))
		return
	}

	corrID := uuid.New().String()
	replyTopic := "order-reply"

	o.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	if err := publish(ordersTopic, corrID, replyTopic, o); err != nil {
		log.Println("[ERROR] publish to orders error:", err)
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("failed to publish"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	w.Write([]byte(`{"status":"queued"}`))
}

// func notifyHandler(w http.ResponseWriter, r *http.Request) {
// 	var payload map[string]any
// 	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
// 		w.WriteHeader(http.StatusBadRequest)
// 		w.Write([]byte(err.Error()))
// 		return
// 	}
// 	if err := publish(notifsTopic, payload); err != nil {
// 		w.WriteHeader(http.StatusInternalServerError)
// 		w.Write([]byte("failed to publish"))
// 		return
// 	}
// 	w.WriteHeader(http.StatusAccepted)
// }

func consumeReplies() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "gateway-reply-consumer",
		Topic:    "order-reply",
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Println("reply read error:", err)
			continue
		}

		log.Printf("[RECV] offset=%d partition=%d key=%s headers=%v value=%s\n", m.Offset, m.Partition, string(m.Key), m.Headers, string(m.Value))
		var corrID string
		for _, h := range m.Headers {
			if h.Key == "correlationId" {
				corrID = string(h.Value)
			}
		}
		if corrID != "" {
			if ch, ok := replyChans.Load(corrID); ok {
				ch.(chan []byte) <- m.Value
				replyChans.Delete(corrID)
			}
		}
	}
}

func main() {
	ordersTopic = getenv("ORDERS_TOPIC", "orders")
	notifsTopic = getenv("NOTIFS_TOPIC", "notifications")
	brokers = strings.Split(getenv("KAFKA_BROKERS", "kafka:9092"), ",")

	http.HandleFunc("/api/orders", createOrderHandler)
	// http.HandleFunc("/api/notify", notifyHandler)

	go consumeReplies()

	port := getenv("PORT", "8080")
	log.Println("[INFO] gateway started on :" + port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

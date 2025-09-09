package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

var (
	ordersTopic string
	notifsTopic string
	brokers     []string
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

func publish(topic string, v any) error {
	w := newWriter(topic)
	defer w.Close()
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return w.WriteMessages(ctx, kafka.Message{Value: b})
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
	o.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	if err := publish(ordersTopic, o); err != nil {
		log.Println("publish to orders error:", err)
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("failed to publish"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	w.Write([]byte(`{"status":"queued"}`))
}

func notifyHandler(w http.ResponseWriter, r *http.Request) {
	var payload map[string]any
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(err.Error()))
		return
	}
	if err := publish(notifsTopic, payload); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("failed to publish"))
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func main() {
	ordersTopic = getenv("ORDERS_TOPIC", "orders")
	notifsTopic = getenv("NOTIFS_TOPIC", "notifications")
	brokers = strings.Split(getenv("KAFKA_BROKERS", "kafka:9092"), ",")

	http.HandleFunc("/api/orders", createOrderHandler)
	http.HandleFunc("/api/notify", notifyHandler)

	port := getenv("PORT", "8080")
	log.Println("gateway started on :" + port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

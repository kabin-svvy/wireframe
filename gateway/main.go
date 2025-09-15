package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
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

func ensureTopic(brokers []string, topic string) error {
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return fmt.Errorf("[FATAL] failed to dial kafka: %v", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("[FATAL] failed to get controller: %v", err)
	}
	controllerAddr := controller.Host + ":" + strconv.Itoa(controller.Port)
	controllerConn, err := kafka.Dial("tcp", controllerAddr)
	if err != nil {
		return fmt.Errorf("[FATAL] failed to dial controller: %v", err)
	}
	defer controllerConn.Close()

	err = controllerConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	})
	if err != nil {
		return fmt.Errorf("[WARN] create topic %s error (maybe exists): %v", topic, err)
	} else {
		log.Printf("[BOOT] topic %s created", topic)
		return nil
	}
}

func reply(topic, corrID string) (map[string]any, error) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  "gateway-replies",
		Topic:    topic,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer r.Close()

	timeoutCtx, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()

	for {
		m, err := r.ReadMessage(timeoutCtx)
		if err != nil {
			return nil, fmt.Errorf("timeout waiting reply: %w", err)
		}

		var resp map[string]any
		if err := json.Unmarshal(m.Value, &resp); err != nil {
			continue
		}

		for _, h := range m.Headers {
			if h.Key == "correlationId" && string(h.Value) == corrID {
				return resp, nil
			}
		}
	}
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

	if err := ensureTopic(brokers, ordersTopic); err != nil {
		log.Println("[ERROR] ensure topic orders error:", err)
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("failed to ensure topic"))
		return
	}

	if err := publish(ordersTopic, corrID, replyTopic, o); err != nil {
		log.Println("[ERROR] publish to orders error:", err)
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("failed to publish"))
		return
	}

	// res, err := reply(replyTopic, corrID)
	// if err != nil {
	// 	log.Println("[ERROR] reply from orders error:", err)
	// 	w.WriteHeader(http.StatusInternalServerError)
	// 	w.Write([]byte("failed to publish"))
	// 	return
	// }

	// log.Printf("[INFO] reply from orders %v", res)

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

func main() {
	ordersTopic = getenv("ORDERS_TOPIC", "orders")
	notifsTopic = getenv("NOTIFS_TOPIC", "notifications")
	brokers = strings.Split(getenv("KAFKA_BROKERS", "kafka:9092"), ",")

	http.HandleFunc("/api/orders", createOrderHandler)
	// http.HandleFunc("/api/notify", notifyHandler)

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

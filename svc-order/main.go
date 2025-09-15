package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

type Order struct {
	OrderID   string  `json:"orderId"`
	UserID    string  `json:"userId"`
	Amount    float64 `json:"amount"`
	CreatedAt string  `json:"createdAt"`
}

func main() {

	brokers := strings.Split(getenv("KAFKA_BROKERS", "kafka:9092"), ",")
	topic := getenv("TOPIC", "orders")
	group := getenv("GROUP_ID", "order-svc")

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  group,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer r.Close()
	log.Printf("[BOOT] svc-order started, brokers=%v topic=%s group=%s\n", brokers, topic, group)

	for {
		log.Println("[INFO] waiting for new message...")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		m, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			log.Println("[ERROR] read error:", err)
			continue
		}
		log.Printf("[RECV] offset=%d partition=%d key=%s headers=%v value=%s\n",
			m.Offset, m.Partition, string(m.Key), m.Headers, string(m.Value))

		var o Order
		if err := json.Unmarshal(m.Value, &o); err != nil {
			log.Println("[ERROR] unmarshal error:", err)
			continue
		}
		log.Printf("[PROCESS] processing order=%s user=%s amount=%.2f\n", o.OrderID, o.UserID, o.Amount)

		reply := map[string]any{
			"status":  "processed",
			"orderId": o.OrderID,
			"amount":  o.Amount,
		}
		b, _ := json.Marshal(reply)

		log.Printf("[INFO] Reply %v\n", b)

		// var corrID, replyTo string
		// for _, h := range m.Headers {
		// 	if h.Key == "correlationId" {
		// 		corrID = string(h.Value)
		// 	}
		// 	if h.Key == "reply-to" {
		// 		replyTo = string(h.Value)
		// 	}
		// }

		// if replyTo != "" {
		// 	log.Printf("[REPLY] sending reply to topic=%s corrID=%s\n", replyTo, corrID)
		// 	w := kafka.NewWriter(kafka.WriterConfig{
		// 		Brokers: brokers,
		// 		Topic:   replyTo,
		// 	})
		// 	err := w.WriteMessages(context.Background(), kafka.Message{
		// 		Value: b,
		// 		Headers: []kafka.Header{
		// 			{Key: "correlationId", Value: []byte(corrID)},
		// 		},
		// 	})
		// 	if err != nil {
		// 		log.Println("[ERROR] failed to send reply:", err)
		// 	} else {
		// 		log.Printf("[SENT] reply sent successfully to %s\n", replyTo)
		// 	}
		// 	w.Close()
		// } else {
		// 	log.Println("[INFO] no reply-to header, skipping response")
		// }
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

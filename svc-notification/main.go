package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"

	kafka "github.com/segmentio/kafka-go"
)

var brokers []string

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	topic := getenv("TOPIC", "notifications")
	groupID := getenv("GROUP_ID", "notif-svc")
	brokers = strings.Split(getenv("KAFKA_BROKERS", "kafka:9092"), ",")

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer r.Close()

	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Println("read error:", err)
			continue
		}

		var payload map[string]any
		if err := json.Unmarshal(m.Value, &payload); err != nil {
			log.Println("unmarshal error:", err)
			continue
		}
		log.Println("notify:", payload)

		ack := map[string]any{
			"status": "notified",
			"data":   payload,
		}
		b, _ := json.Marshal(ack)

		var corrID string
		var replyTo string
		for _, h := range m.Headers {
			if h.Key == "correlationId" {
				corrID = string(h.Value)
			}
			if h.Key == "reply-to" {
				replyTo = string(h.Value)
			}
		}

		if replyTo != "" {
			w := kafka.NewWriter(kafka.WriterConfig{
				Brokers: brokers,
				Topic:   replyTo,
			})
			w.WriteMessages(context.Background(), kafka.Message{
				Value: b,
				Headers: []kafka.Header{
					{Key: "correlationId", Value: []byte(corrID)},
				},
			})
			w.Close()
		}
	}
}

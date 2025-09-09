package main

import (
	"context"
	"log"
	"os"
	"strings"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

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
	log.Printf("order service consuming topic=%s group=%s kafka=%v\n", topic, group, brokers)

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		m, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			log.Println("read error:", err)
			continue
		}
		log.Printf("Order received: offset=%d key=%s value=%s\n", m.Offset, string(m.Key), string(m.Value))
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

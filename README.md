# Go + Kafka (Event-Driven) — API Gateway + Microservices

โครงนี้เป็นสตาร์ทเตอร์ที่รันได้ด้วย `docker-compose`:

* **Kafka (KRaft, single-node)**
* **Kafka UI (Provectus Kafka-UI)** — ดู topic/consumer/group ได้
* **Prometheus + kafka-exporter** — metrics เบื้องต้น (lag, brokers)
* **Grafana** — dashboard ต่อ Prometheus ได้
* **API Gateway (Golang)** — รับ HTTP แล้ว publish event → Kafka
* **Order Service (Golang)** — consume topic `orders`
* **Notification Service (Golang)** — consume topic `notifications`

> หมายเหตุ: โค้ดเน้นความเรียบง่ายเพื่อเริ่มต้น/POC สามารถแตกต่อยอดได้ตามต้องการ

---

## 1) โครงสร้างโปรเจ็กต์

```
.
├─ docker-compose.yml
├─ prometheus/
│  └─ prometheus.yml
├─ grafana/
│  └─ provisioning/
│     └─ datasources/
│        └─ prometheus.yaml
├─ gateway/
│  ├─ go.mod
│  ├─ go.sum (auto)
│  ├─ Dockerfile
│  └─ main.go
├─ svc-order/
│  ├─ go.mod
│  ├─ Dockerfile
│  └─ main.go
└─ svc-notification/
   ├─ go.mod
   ├─ Dockerfile
   └─ main.go
```

---

## 2) docker-compose.yml

```yaml
version: "3.9"

services:
  kafka:
    image: bitnami/kafka:3.7.0
    container_name: kafka
    environment:
      - BITNAMI_DEBUG=yes
      - KAFKA_ENABLE_KRAFT=yes
      - KAFKA_CFG_NODE_ID=1
      - KAFKA_CFG_PROCESS_ROLES=broker,controller
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@kafka:9093
      - KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true
      - KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR=1
      - KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR=1
      - KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
      - ALLOW_PLAINTEXT_LISTENER=yes
      # สำหรับ JMX/Kafka Exporter (optional ถ้าจะใช้ jmx_exporter)
      # - KAFKA_JMX_PORT=9997
    ports:
      - "9092:9092"
    healthcheck:
      test: ["CMD", "bash", "-lc", "/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list || exit 1"]
      interval: 10s
      timeout: 10s
      retries: 10

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    environment:
      - KAFKA_CLUSTERS_0_NAME=local
      - KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092
    ports:
      - "8081:8080"

  kafka-exporter:
    image: danielqsj/kafka-exporter:latest
    container_name: kafka-exporter
    depends_on:
      - kafka
    command:
      - "--kafka.server=kafka:9092"
    ports:
      - "9308:9308"

  prometheus:
    image: prom/prometheus:latest
    container_name: prometheus
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    ports:
      - "9090:9090"
    depends_on:
      - kafka-exporter

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    environment:
      - GF_SECURITY_ADMIN_USER=admin
      - GF_SECURITY_ADMIN_PASSWORD=admin
    volumes:
      - ./grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro
    ports:
      - "3000:3000"
    depends_on:
      - prometheus

  gateway:
    build: ./gateway
    container_name: gateway
    environment:
      - PORT=8080
      - KAFKA_BROKERS=kafka:9092
      - ORDERS_TOPIC=orders
      - NOTIFS_TOPIC=notifications
    ports:
      - "8080:8080"
    depends_on:
      - kafka

  svc-order:
    build: ./svc-order
    container_name: svc-order
    environment:
      - KAFKA_BROKERS=kafka:9092
      - TOPIC=orders
      - GROUP_ID=order-svc
    depends_on:
      - kafka

  svc-notification:
    build: ./svc-notification
    container_name: svc-notification
    environment:
      - KAFKA_BROKERS=kafka:9092
      - TOPIC=notifications
      - GROUP_ID=notif-svc
    depends_on:
      - kafka
```

---

## 3) Prometheus config — `prometheus/prometheus.yml`

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: prometheus
    static_configs:
      - targets: ["prometheus:9090"]

  - job_name: kafka-exporter
    static_configs:
      - targets: ["kafka-exporter:9308"]
```

---

## 4) Grafana datasource provisioning — `grafana/provisioning/datasources/prometheus.yaml`

```yaml
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
```

> เข้า Grafana ที่ `http://localhost:3000` (admin/admin) แล้ว Import Dashboard ที่เกี่ยวกับ Kafka Exporter ได้จาก Grafana.com (เช่น Kafka Exporter / Consumer Lag) หรือสร้าง Dashboard เอง

---

## 5) โค้ด Gateway (Go) — `gateway/main.go`

```go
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
	if err != nil { return err }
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
	if v := os.Getenv(k); v != "" { return v }
	return def
}
```

### `gateway/go.mod`

```go
module gateway

go 1.22

require github.com/segmentio/kafka-go v0.4.45
```

### `gateway/Dockerfile`

```dockerfile
# Build stage
FROM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod .
RUN go mod download
COPY . .
RUN go build -o gateway

# Run stage
FROM alpine:3.20
WORKDIR /app
COPY --from=build /app/gateway /usr/local/bin/gateway
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/gateway"]
```

---

## 6) โค้ด Order Service (Go) — `svc-order/main.go`

```go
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
	log.Printf("order service consuming topic=%s group=%s\n", topic, group)

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		m, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			log.Println("read error:", err)
			continue
		}
		log.Printf("Order received: offset=%d key=%s value=%s\n", m.Offset, string(m.Key), string(m.Value))
		// TODO: ทำงานจริง เช่น validate, persist, แล้ว emit event ต่อไป
	}
}

func getenv(k, def string) string { if v := os.Getenv(k); v != "" { return v }; return def }
```

### `svc-order/go.mod`

```go
module svc-order

go 1.22

require github.com/segmentio/kafka-go v0.4.45
```

### `svc-order/Dockerfile`

```dockerfile
FROM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod .
RUN go mod download
COPY . .
RUN go build -o svc-order

FROM alpine:3.20
WORKDIR /app
COPY --from=build /app/svc-order /usr/local/bin/svc-order
ENTRYPOINT ["/usr/local/bin/svc-order"]
```

---

## 7) โค้ด Notification Service (Go) — `svc-notification/main.go`

```go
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
	topic := getenv("TOPIC", "notifications")
	group := getenv("GROUP_ID", "notif-svc")

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  group,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer r.Close()
	log.Printf("notification service consuming topic=%s group=%s\n", topic, group)

	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		m, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			log.Println("read error:", err)
			continue
		}
		log.Printf("Notification received: %s\n", string(m.Value))
		// TODO: ส่งอีเมล/ไลน์/SMS ฯลฯ
	}
}

func getenv(k, def string) string { if v := os.Getenv(k); v != "" { return v }; return def }
```

### `svc-notification/go.mod`

```go
module svc-notification

go 1.22

require github.com/segmentio/kafka-go v0.4.45
```

### `svc-notification/Dockerfile`

```dockerfile
FROM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod .
RUN go mod download
COPY . .
RUN go build -o svc-notification

FROM alpine:3.20
WORKDIR /app
COPY --from=build /app/svc-notification /usr/local/bin/svc-notification
ENTRYPOINT ["/usr/local/bin/svc-notification"]
```

---

## 8) วิธีรัน

```bash
# 1) สร้าง image และรันทุกอย่าง
docker compose up -d --build

# 2) ตรวจสอบสถานะ
docker compose ps

# 3) เปิด UI ต่าง ๆ
# Kafka UI:       http://localhost:8081
# Prometheus:     http://localhost:9090
# Grafana:        http://localhost:3000 (admin / admin)
# Gateway API:    http://localhost:8080
```

### ทดสอบ Publish ผ่าน Gateway

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"O-1001","userId":"U-42","amount":199.0}'

curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "orderId": "ORD001",
    "userId": "USER123",
    "amount": 199.99
  }'

curl -X POST http://localhost:8080/api/notify \
  -H 'Content-Type: application/json' \
  -d '{"type":"WELCOME","to":"user@example.com"}'

curl -X POST http://localhost:8080/api/notify \
  -H "Content-Type: application/json" \
  -d '{
    "channel": "email",
    "to": "test@example.com",
    "message": "Your order has been shipped!"
  }'
```

ดูข้อความวิ่งที่ **Kafka UI** (topic `orders`, `notifications`) หรือดู log ของ service:

```bash
docker logs -f svc-order
# และ
docker logs -f svc-notification
```

---

## 9) ขยายเพิ่มเติม (ทางเลือก)

* ใช้ **Redpanda Console** แทน Kafka UI ได้ (สวยและครบ) — แต่ยังคง Kafka ได้
* เพิ่ม **kafka-lag-exporter** (Lightbend) และ **JMX Exporter** สำหรับ broker metrics เชิงลึก
* เปลี่ยน Gateway ให้ทำ **gRPC** และ/หรือ **JWT Auth / Rate Limit**
* แยก environment เป็น Dev/Prod และใส่ **retry/backoff/DLQ** (เช่น topic `orders-dlq`)

---

## 10) Troubleshooting สั้น ๆ

* Kafka UI ต่อไม่ได้ → รอ healthcheck ของ `kafka` ผ่านก่อน, ตรวจ env `BOOTSTRAPSERVERS`
* Consumer ไม่อ่าน → เช็ค `GROUP_ID`, `TOPIC` และสิทธิ์ auto-create topic
* Ports ซ้ำบนเครื่อง → เปลี่ยน mapping ใน compose (`8081`, `9090`, `3000`, `8080`)

---

พร้อมใช้งานครับ ✅  ถ้าต้องการให้ผม **แพ็กเป็น zip** หรือเพิ่ม **Dockerfile multi-arch** / **Makefile** บอกได้เลย

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shopify/sarama"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"net/http"
)

// Performance metrics
var (
	messagesSent = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "performance_messages_sent_total",
		},
		[]string{"producer_id", "topic"},
	)
	messagesFailed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "performance_messages_failed_total",
		},
		[]string{"producer_id", "topic"},
	)
	messageLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "performance_message_latency_seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"producer_id", "topic"},
	)
	messagesPerSecond = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "performance_messages_per_second",
		},
		[]string{"producer_id", "topic"},
	)
)

// TransactionEvent represents a transaction event
type TransactionEvent struct {
	TransactionID string    `json:"transaction_id"`
	UserID        string    `json:"user_id"`
	Amount        float64   `json:"amount"`
	Currency      string    `json:"currency"`
	MerchantID    string    `json:"merchant_id"`
	Category      string    `json:"category"`
	Location      Location  `json:"location"`
	Timestamp     time.Time `json:"timestamp"`
	DeviceType    string    `json:"device_type"`
	PaymentMethod string    `json:"payment_method"`
	FraudScore    float64   `json:"fraud_score"`
}

// Location represents geographic location
type Location struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// PerformanceTest configuration
type PerformanceTest struct {
	EventsPerMinute  int
	DurationMinutes  int
	Producers        int
	Topic            string
	BootstrapServers string
	MetricsPort      int
}

// Producer represents a Kafka producer
type Producer struct {
	ID               int
	Config           *PerformanceTest
	Producer         sarama.SyncProducer
	MessagesSent     int64
	MessagesFailed   int64
	StartTime        time.Time
	Running          bool
	mu               sync.Mutex
}

// GenerateTransactionEvent generates a random transaction event
func GenerateTransactionEvent() TransactionEvent {
	merchants := []string{"amazon", "walmart", "target", "starbucks", "mcdonalds", "uber", "lyft", "netflix"}
	categories := []string{"food", "transport", "entertainment", "shopping", "utilities", "healthcare"}
	devices := []string{"mobile", "desktop", "tablet"}
	paymentMethods := []string{"credit_card", "debit_card", "digital_wallet"}

	return TransactionEvent{
		TransactionID: fmt.Sprintf("txn_%d_%d", time.Now().UnixNano(), rand.Intn(10000)),
		UserID:        fmt.Sprintf("user_%d", rand.Intn(90000)+10000),
		Amount:        rand.Float64()*990 + 10,
		Currency:      "USD",
		MerchantID:    merchants[rand.Intn(len(merchants))],
		Category:      categories[rand.Intn(len(categories))],
		Location: Location{
			Latitude:  rand.Float64() + 37.0,
			Longitude: rand.Float64() - 122.5,
		},
		Timestamp:     time.Now(),
		DeviceType:    devices[rand.Intn(len(devices))],
		PaymentMethod: paymentMethods[rand.Intn(len(paymentMethods))],
		FraudScore:    rand.Float64(),
	}
}

// NewProducer creates a new Kafka producer
func NewProducer(id int, config *PerformanceTest) (*Producer, error) {
	saramaConfig := sarama.NewConfig()
	saramaConfig.Producer.Return.Successes = true
	saramaConfig.Producer.Return.Errors = true
	saramaConfig.Producer.RequiredAcks = sarama.WaitForAll
	saramaConfig.Producer.Retry.Max = 3
	saramaConfig.Producer.Compression = sarama.SnappyCompression

	producer, err := sarama.NewSyncProducer([]string{config.BootstrapServers}, saramaConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %v", err)
	}

	return &Producer{
		ID:       id,
		Config:   config,
		Producer: producer,
		StartTime: time.Now(),
		Running:  true,
	}, nil
}

// Start starts the producer
func (p *Producer) Start(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	defer p.Producer.Close()

	eventsPerSecond := float64(p.Config.EventsPerMinute) / 60.0 / float64(p.Config.Producers)
	interval := time.Duration(float64(time.Second) / eventsPerSecond)

	log.Printf("Producer %d starting: %.2f events/sec", p.ID, eventsPerSecond)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("Producer %d stopping", p.ID)
			return
		case <-ticker.C:
			p.sendMessage()
		}
	}
}

// sendMessage sends a single message
func (p *Producer) sendMessage() {
	event := GenerateTransactionEvent()
	eventJSON, err := json.Marshal(event)
	if err != nil {
		log.Printf("Producer %d: failed to marshal event: %v", p.ID, err)
		return
	}

	start := time.Now()
	msg := &sarama.ProducerMessage{
		Topic: p.Config.Topic,
		Key:   sarama.StringEncoder(event.UserID),
		Value: sarama.StringEncoder(eventJSON),
	}

	partition, offset, err := p.Producer.SendMessage(msg)
	if err != nil {
		atomic.AddInt64(&p.MessagesFailed, 1)
		messagesFailed.WithLabelValues(fmt.Sprintf("%d", p.ID), p.Config.Topic).Inc()
		log.Printf("Producer %d: failed to send message: %v", p.ID, err)
		return
	}

	latency := time.Since(start).Seconds()
	atomic.AddInt64(&p.MessagesSent, 1)
	
	messagesSent.WithLabelValues(fmt.Sprintf("%d", p.ID), p.Config.Topic).Inc()
	messageLatency.WithLabelValues(fmt.Sprintf("%d", p.ID), p.Config.Topic).Observe(latency)

	// Update throughput metric
	elapsed := time.Since(p.StartTime).Seconds()
	if elapsed > 0 {
		throughput := float64(atomic.LoadInt64(&p.MessagesSent)) / elapsed
		messagesPerSecond.WithLabelValues(fmt.Sprintf("%d", p.ID), p.Config.Topic).Set(throughput)
	}

	if atomic.LoadInt64(&p.MessagesSent)%1000 == 0 {
		log.Printf("Producer %d: sent %d messages (partition: %d, offset: %d)", 
			p.ID, atomic.LoadInt64(&p.MessagesSent), partition, offset)
	}
}

// RunPerformanceTest runs the performance test
func RunPerformanceTest(config *PerformanceTest) error {
	// Register Prometheus metrics
	prometheus.MustRegister(messagesSent)
	prometheus.MustRegister(messagesFailed)
	prometheus.MustRegister(messageLatency)
	prometheus.MustRegister(messagesPerSecond)

	// Start metrics server
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Printf("Starting metrics server on port %d", config.MetricsPort)
		if err := http.ListenAndServe(fmt.Sprintf(":%d", config.MetricsPort), nil); err != nil {
			log.Printf("Metrics server error: %v", err)
		}
	}()

	// Create producers
	var producers []*Producer
	for i := 0; i < config.Producers; i++ {
		producer, err := NewProducer(i, config)
		if err != nil {
			return fmt.Errorf("failed to create producer %d: %v", i, err)
		}
		producers = append(producers, producer)
	}

	// Setup context with timeout
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(config.DurationMinutes)*time.Minute)
	defer cancel()

	// Setup signal handling
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)
	go func() {
		<-sigChan
		log.Println("Received interrupt signal, stopping producers...")
		cancel()
	}()

	// Start producers
	var wg sync.WaitGroup
	for _, producer := range producers {
		wg.Add(1)
		go producer.Start(ctx, &wg)
	}

	// Wait for completion
	wg.Wait()

	// Print summary
	var totalSent, totalFailed int64
	for _, producer := range producers {
		totalSent += atomic.LoadInt64(&producer.MessagesSent)
		totalFailed += atomic.LoadInt64(&producer.MessagesFailed)
	}

	log.Printf("Performance test completed:")
	log.Printf("  Total messages sent: %d", totalSent)
	log.Printf("  Total messages failed: %d", totalFailed)
	log.Printf("  Success rate: %.2f%%", float64(totalSent)/float64(totalSent+totalFailed)*100)

	return nil
}

func main() {
	eventsPerMinute := flag.Int("events-per-minute", 100000, "Events per minute")
	durationMinutes := flag.Int("duration-minutes", 10, "Test duration in minutes")
	producers := flag.Int("producers", 4, "Number of producer goroutines")
	topic := flag.String("topic", "transactions", "Kafka topic")
	bootstrapServers := flag.String("bootstrap-servers", "localhost:9092", "Kafka bootstrap servers")
	metricsPort := flag.Int("metrics-port", 8000, "Metrics server port")
	flag.Parse()

	config := &PerformanceTest{
		EventsPerMinute:  *eventsPerMinute,
		DurationMinutes:  *durationMinutes,
		Producers:        *producers,
		Topic:            *topic,
		BootstrapServers: *bootstrapServers,
		MetricsPort:      *metricsPort,
	}

	log.Printf("Starting performance test:")
	log.Printf("  Events per minute: %d", config.EventsPerMinute)
	log.Printf("  Duration: %d minutes", config.DurationMinutes)
	log.Printf("  Producers: %d", config.Producers)
	log.Printf("  Topic: %s", config.Topic)
	log.Printf("  Bootstrap servers: %s", config.BootstrapServers)
	log.Printf("  Metrics port: %d", config.MetricsPort)

	if err := RunPerformanceTest(config); err != nil {
		log.Fatalf("Performance test failed: %v", err)
	}
}

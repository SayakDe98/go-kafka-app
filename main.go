package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	broker = "localhost:9092"
	topic  = "demo-topic"
	group  = "demo-group"
)

// Producer
func produce() {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{broker},
		Topic:   topic,
	})

	for i := 0; i < 10; i++ {
		msg := fmt.Sprintf("message-%d", i)

		err := writer.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(fmt.Sprintf("%d", i)),
				Value: []byte(msg),
			},
		)

		if err != nil {
			log.Fatal("write error:", err)
		}

		fmt.Println("Produced:", msg)
		time.Sleep(2 * time.Second)
	}

	writer.Close()
}

// Consumer
func consume() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: group,
	})

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Fatal("read error:", err)
		}

		fmt.Println("Consumed:", string(msg.Value))
	}
}

func main() {
	// Run consumer in background
	go consume()

	// Start producer
	produce()

	// Keep app alive
	select {}
}

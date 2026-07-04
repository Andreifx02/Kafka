package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	topicName := os.Getenv("KAFKA_TOPIC")

	if brokersEnv == "" || topicName == "" {
		log.Fatal("Missing KAFKA_BROKERS or KAFKA_TOPIC")
	}

	brokers := strings.Split(brokersEnv, ",")

	log.Printf("Producer started. Connecting to %v", brokers)

	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    topicName,
		Balancer: &kafka.LeastBytes{},
		BatchSize: 100,
		Logger:   nil,
	}

	defer w.Close()

	i := 1
	for {
		msg := kafka.Message{
			Key:   []byte(fmt.Sprintf("key-%d", i)),
			Value: []byte(fmt.Sprintf("Message #%d at %s", i, time.Now().Format(time.RFC3339))),
			Headers: []kafka.Header{
				{Key: "Source", Value: []byte("GoProducer")},
			},
		}

		err := w.WriteMessages(context.Background(), msg)
		
		if err != nil {
			if err == context.Canceled {
				break
			}
			log.Printf("Failed to write msg %d: %v. Retrying...", i, err)
			time.Sleep(2 * time.Second)
			continue
		}

		log.Printf("Sent Msg#%d (%s)", i, time.Now().Format("15:04:05"))
		i++
		time.Sleep(1 * time.Second)
	}
}
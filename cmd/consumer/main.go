package main

import (
	"context"
	"log"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	topicName := os.Getenv("KAFKA_TOPIC")
	groupID := os.Getenv("KAFKA_GROUP_ID")
	consumerID := os.Getenv("CONSUMER_ID")

	if brokersEnv == "" || topicName == "" || groupID == "" {
		log.Fatal("Missing KAFKA_BROKERS, KAFKA_TOPIC or KAFKA_GROUP_ID")
	}

	if consumerID == "" {
		consumerID = "unknown-consumer"
	}

	brokers := strings.Split(brokersEnv, ",")

	log.Printf("[%s] Starting consumer... Group: %s | Brokers: %v", consumerID, groupID, brokers)

	ctx := context.Background()

	createReader := func() *kafka.Reader {
		return kafka.NewReader(kafka.ReaderConfig{
			Brokers:         brokers,
			GroupID:         groupID,
			Topic:           topicName,
			MinBytes:        10e3,            
			MaxBytes:        10e6,            
			MaxWait:         10 * time.Second,
			StartOffset:     kafka.LastOffset, 
			ReadLagInterval: 0,                
			CommitInterval:  5 * time.Second,
		})
	}

	reader := createReader()
	defer reader.Close()

	for {
		m, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break 
			}
			
			log.Printf("[%s] Error fetching message: %v. Reconnecting...", consumerID, err)
			
			reader.Close()
			
			time.Sleep(2 * time.Second)

			reader = createReader()
			continue
		}

		log.Printf("[%s] P%d/O%d: %s", consumerID, m.Partition, m.Offset, string(m.Value))

		
		time.Sleep(500 * time.Millisecond) 

		if err := reader.CommitMessages(ctx, m); err != nil {
			log.Printf("[%s] Commit error: %v", consumerID, err)
		} else {
		}
	}

	log.Printf("[%s] Stopped.", consumerID)
}
package bookoverflow_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/bookoverflow"
	"github.com/onsi/gomega"
	"github.com/segmentio/kafka-go"
)

// givenUniqueTopic creates a topic of its own for a spec, and returns its name.
func givenUniqueTopic(t ginkgoTB) string {
	raw := make([]byte, 4)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	topic := topicBase + "-" + hex.EncodeToString(raw)
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	return topic
}

// readOneSuggestion reads the first message on topic from the beginning, and decodes it. It returns an empty
// message if none has arrived yet.
func readOneSuggestion(topic string) bookoverflow.SuggestionMessage {
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, Partition: 0, MinBytes: 1, MaxBytes: 1 << 20,
		MaxWait: 200 * time.Millisecond, StartOffset: kafka.FirstOffset})
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	message, err := reader.ReadMessage(ctx)
	if err != nil {
		return bookoverflow.SuggestionMessage{}
	}
	var decoded bookoverflow.SuggestionMessage
	gomega.Expect(schemaRegistry().Decode(context.Background(), message.Value, &decoded)).To(gomega.Succeed())
	return decoded
}

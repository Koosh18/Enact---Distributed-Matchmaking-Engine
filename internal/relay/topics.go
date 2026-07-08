package relay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"

	"github.com/segmentio/kafka-go"
)

// Topics the system uses, and the partition count they MUST have. 12 partitions is load-
// bearing: it's the ordering + ownership granularity (§10.1, §11). We create them explicitly
// on startup so we never depend on Kafka's auto-create (which uses the broker default of 1
// partition and would silently collapse partitioned ownership to a single partition).
var requiredTopics = []struct {
	Name       string
	Partitions int
}{
	{Topic, 12},
	{Topic + ".retry", 12},
	{Topic + ".dlq", 12},
}

// EnsureTopics creates the required topics with the correct partition counts if they don't
// already exist. Idempotent: a "topic already exists" error is ignored. Must run BEFORE any
// producer/consumer touches the topic, so auto-create can't win the race with 1 partition.
func EnsureTopics(ctx context.Context, brokers []string) error {
	if len(brokers) == 0 {
		return errors.New("no brokers")
	}
	conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		return fmt.Errorf("dial kafka: %w", err)
	}
	defer conn.Close()

	// Find the controller broker — CreateTopics must be issued against it.
	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("controller: %w", err)
	}
	cc, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("dial controller: %w", err)
	}
	defer cc.Close()

	cfgs := make([]kafka.TopicConfig, len(requiredTopics))
	for i, t := range requiredTopics {
		cfgs[i] = kafka.TopicConfig{Topic: t.Name, NumPartitions: t.Partitions, ReplicationFactor: 1}
	}
	// CreateTopics is idempotent enough: it returns an error only if it can't create; an
	// already-existing topic is reported per-topic and safely ignored by kafka-go here.
	if err := cc.CreateTopics(cfgs...); err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	return nil
}

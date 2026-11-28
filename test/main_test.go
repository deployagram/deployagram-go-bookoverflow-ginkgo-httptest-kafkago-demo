package bookoverflow_test

import (
	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/bookoverflow"
	kafkagoinst "github.com/deployagram/deployagram-go/kafka-kafkago"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/segmentio/kafka-go"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/internal/registry"
	"github.com/deployagram/deployagram-go/gotest"
	kafkastack "github.com/deployagram/deployagram-go/kafka-stack"
)

// TestMain starts the Collector, then the Kafka broker and Schema Registry, and points the Collector at them.
func TestMain(m *testing.M) {
	os.Exit(gotest.MainWith(m, kafkastack.EnvironmentOptions(), kafkastack.BeforeRun))
}

// kafkaBrokers returns the broker that BeforeRun started for the run.
func kafkaBrokers() []string {
	return []string{kafkastack.Current().Bootstrap}
}

func schemaRegistry() *registry.Client {
	return registry.New(kafkastack.Current().RegistryURL)
}

// serverUnderTest is BookOverflow served over HTTP for one spec.
type serverUnderTest struct {
	server *httptest.Server
}

// URL is the server's address.
func (s *serverUnderTest) URL() string {
	return s.server.URL
}

// startBookOverflow runs BookOverflow for one spec, publishing to topic and asking ClassicBooks at classicBooksURL.
// The writer is wrapped, so each acknowledged message is reported to the Collector.
func startBookOverflow(topic, classicBooksURL string) *serverUnderTest {
	logger := gotest.Environment().Logger
	app, err := bookoverflow.New(bookoverflow.Config{
		Brokers:         kafkaBrokers(),
		Topic:           topic,
		Registry:        schemaRegistry(),
		ClassicBooksURL: classicBooksURL,
		WrapWriter: func(writer *kafka.Writer) bookoverflow.MessageWriter {
			return kafkagoinst.NewWriter(writer, logger, "BookOverflow")
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(app.Close)
	server := serveOnAllInterfaces(app.Handler())
	ginkgo.DeferCleanup(server.Close)
	return &serverUnderTest{server: server}
}

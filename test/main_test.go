package bookoverflow_test

import (
	"context"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/bookoverflow"
	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/internal/registry"
	kafkastack "github.com/deployagram/deployagram-go/kafka-stack"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

// brokers and registryURL point at the Kafka stack that TestMain starts for the package.
var (
	brokers     []string
	registryURL string
)

// TestMain starts one Kafka broker and Schema Registry for the package, and stops them after the tests.
func TestMain(m *testing.M) {
	stack, err := kafkastack.Start(context.Background())
	if err != nil {
		os.Stderr.WriteString("could not start Kafka: " + err.Error() + "\n")
		os.Exit(1)
	}
	brokers = []string{stack.Bootstrap}
	registryURL = stack.RegistryURL
	code := m.Run()
	stack.Stop()
	os.Exit(code)
}

func schemaRegistry() *registry.Client {
	return registry.New(registryURL)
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
func startBookOverflow(topic, classicBooksURL string) *serverUnderTest {
	app, err := bookoverflow.New(bookoverflow.Config{
		Brokers:         brokers,
		Topic:           topic,
		Registry:        schemaRegistry(),
		ClassicBooksURL: classicBooksURL,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(app.Close)
	server := httptest.NewServer(app.Handler())
	ginkgo.DeferCleanup(server.Close)
	return &serverUnderTest{server: server}
}

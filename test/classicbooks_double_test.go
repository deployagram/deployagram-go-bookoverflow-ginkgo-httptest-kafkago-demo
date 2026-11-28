package bookoverflow_test

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/bookoverflow"
	"github.com/onsi/ginkgo/v2"
)

// classicBooksDouble is a stand-in for ClassicBooks. It answers GET /ClassicBooks/random with one book.
type classicBooksDouble struct {
	server *httptest.Server
	port   int
}

func startClassicBooksDouble(t ginkgoTB, book bookoverflow.BookSuggestion) *classicBooksDouble {
	t.Helper()
	// Listens on every interface, so the Proxy, in Docker, can reach it through host.docker.internal.
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	double := &classicBooksDouble{port: listener.Addr().(*net.TCPAddr).Port}
	double.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/ClassicBooks/random" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(book)
	}))
	double.server.Listener.Close()
	double.server.Listener = listener
	double.server.Start()
	ginkgo.DeferCleanup(double.server.Close)
	return double
}

// Port is the double's port on this machine.
func (d *classicBooksDouble) Port() int {
	return d.port
}

// URL is the double's address as the application calls it.
func (d *classicBooksDouble) URL() string {
	return d.server.URL
}

// ginkgoTB is the part of testing.TB the helpers use. Ginkgo's GinkgoT provides it.
type ginkgoTB interface {
	Fatal(args ...any)
	Helper()
}

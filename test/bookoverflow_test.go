package bookoverflow_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/bookoverflow"
	"github.com/deployagram/deployagram-go/core"
	deployagramginkgo "github.com/deployagram/deployagram-go/ginkgo"
	"github.com/deployagram/deployagram-go/gotest"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

// classicBooksRouting sends BookOverflow -> ClassicBooks through the Proxy, which reaches the double on the host.
func classicBooksRouting(port int) map[string]string {
	return core.Route("BookOverflow", "ClassicBooks", "ClassicBooks/random",
		fmt.Sprintf("http://host.docker.internal:%d/ClassicBooks/random", port))
}

var _ = ginkgo.Describe("BookOverflowTest", func() {
	var (
		classicBooks *classicBooksDouble
		topic        string
		server       *serverUnderTest
	)

	ginkgo.BeforeEach(func() {
		classicBooks = startClassicBooksDouble(ginkgo.GinkgoT(), refactoring)
		topic = givenUniqueTopic(ginkgo.GinkgoT())
		server = startBookOverflow(topic, gotest.Environment().ProxyURL)
	})

	// Installed after the BeforeEach above, so the double's port is known when the routing is posted.
	deployagramginkgo.Instrument(deployagramginkgo.Config{
		Name:        "BookOverflowTest",
		ProxyConfig: func() map[string]string { return classicBooksRouting(classicBooks.Port()) },
	})

	ginkgo.It("suggestionIsPublished", func() {
		response := whenSuggestionIsRequested(viaProxy(server.server), "vitest@nodejs.com")

		thenResponseIsTheBook(response, refactoring)
		thenSuggestionIsOnKafka(topic)
	})

	ginkgo.It("rejectsARequestWithoutAnEmail", func() {
		response := whenSuggestionIsRequested(viaProxy(server.server), "")

		thenTheRequestIsRefused(response)
	})
})

func whenSuggestionIsRequested(baseURL, email string) *http.Response {
	req, err := http.NewRequest(http.MethodGet, baseURL+"/BookOverflow/suggestion?email="+email, nil)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	resp, err := testClient.Do(req)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(resp.Body.Close)
	return resp
}

func thenResponseIsTheBook(response *http.Response, expected bookoverflow.BookSuggestion) {
	gomega.Expect(response.StatusCode).To(gomega.Equal(http.StatusOK))
	body, err := io.ReadAll(response.Body)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	var book bookoverflow.BookSuggestion
	gomega.Expect(json.Unmarshal(body, &book)).To(gomega.Succeed())
	gomega.Expect(book).To(gomega.Equal(expected))
}

func thenSuggestionIsOnKafka(topic string) {
	gomega.Eventually(func() bookoverflow.SuggestionMessage {
		return readOneSuggestion(topic)
	}, 20*time.Second, 200*time.Millisecond).Should(gomega.Equal(expectedSuggestion))
}

func thenTheRequestIsRefused(response *http.Response) {
	gomega.Expect(response.StatusCode).To(gomega.Equal(http.StatusBadRequest))
}

package bookoverflow_test

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/deployagram/deployagram-go-bookoverflow-ginkgo-httptest-kafkago-demo/bookoverflow"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

var _ = ginkgo.Describe("BookOverflowTest", func() {
	var (
		classicBooks *classicBooksDouble
		topic        string
		server       *serverUnderTest
	)

	ginkgo.BeforeEach(func() {
		classicBooks = startClassicBooksDouble(ginkgo.GinkgoT(), refactoring)
		topic = givenUniqueTopic(ginkgo.GinkgoT())
		server = startBookOverflow(topic, classicBooks.URL())
	})

	ginkgo.It("suggestionIsPublished", func() {
		response := whenSuggestionIsRequested(server.URL(), "vitest@nodejs.com")

		thenResponseIsTheBook(response, refactoring)
		thenSuggestionIsOnKafka(topic)
	})

	ginkgo.It("rejectsARequestWithoutAnEmail", func() {
		response := whenSuggestionIsRequested(server.URL(), "")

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

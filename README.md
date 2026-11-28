# Deployagram Go BookOverflow Demo (Ginkgo, httptest, kafka-go)

A Go HTTP service that asks ClassicBooks for a random book, publishes the suggestion to Kafka as an Avro message, and
answers with the book. It is the Go port of the Node.js BookOverflow demo, with Ginkgo and Gomega for the tests, the
kafka-go client, and a ClassicBooks `httptest` double reached through the Deployagram HTTP Proxy. Each spec runs
against a real Kafka broker and Confluent Schema Registry in Docker. Together with
`deployagram-go-bookoverflow-gotest-httpmock-franzgo-demo` it covers both Kafka clients and both test styles.

## What it does

`GET /BookOverflow/suggestion?email=...` returns `200 OK` with a book, after publishing the suggestion. Without an
`email` it returns `400 Bad Request`. A request with any method other than GET gets `405`. If ClassicBooks fails,
it returns `500`.

The book comes from `GET {CLASSIC_BOOKS_URL}/ClassicBooks/random`. The message goes to
`ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`, where `__COLON__` stands in for `:`.

## Project layout

```
bookoverflow/         the application: the HTTP handler, the ClassicBooks client, the kafka-go writer
cmd/bookoverflow/     starts the service, from environment settings
bookoverflow/schema/  the Avro schema, embedded in the binary
internal/registry/    Avro encoding and decoding in the Confluent wire format
test/
    suite_test.go               RunSpecs
    main_test.go                TestMain: starts the Collector and Proxy, then the Kafka stack; startBookOverflow
    bookoverflow_test.go        the Ginkgo specs
    classicbooks_double_test.go the ClassicBooks double, listening on every interface for the Proxy
    kafka_support_test.go       creates topics, and reads the published message back
    support_test.go             the sample book and the expected suggestion
```

## Git history

1. `Add failing Ginkgo tests for BookOverflow (kafka-go)`: the specs, before any application code.
2. `Add the BookOverflow application (kafka-go); the Ginkgo tests pass`: the application, with the double called
   directly and no Deployagram code.
3. The Deployagram commit: the Proxy routes ClassicBooks calls to the double, the writer reports each acknowledged
   message, and each spec's end is marked by the `ginkgo` adapter.

## Run the application

```bash
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 CLASSIC_BOOKS_URL=http://localhost:9050 \
  go run ./cmd/bookoverflow
```

## Build

```bash
GOWORK=off go build ./...
```

## Run the tests

The tests need Docker, the images `confluentinc/cp-kafka:7.6.1`, `confluentinc/cp-schema-registry:7.6.1`, and the
Deployagram Collector and Proxy images. The licence files `.env` and `.deployagram` are kept out of git. Copy them from
the Node BookOverflow demo, which is the same application and user. Licences expire, so check the date first.

```bash
set -a; source .env; set +a
go test ./test -v
```

## Deployagram instrumentation

* `TestMain` calls `gotest.MainWith`, starts the Kafka stack after the Collector, and configures the Collector with
  `kafka-stack`.
* The writer is wrapped with `kafka-kafkago`, so each message is reported once the broker acknowledges it.
* `deployagram-go/ginkgo`'s `Instrument` posts the ClassicBooks routing before each spec and marks each spec's end as
  `BookOverflowTest.<It text>`.

## Known limits

* The `deployagram-go` packages are pinned to their published versions, so this repository can be checked out alone.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.

# StreamForge SDK for Go

```sh
go get github.com/YoshrithMalhotra/streamforge/sdk/go/streamforge
```

```go
client := streamforge.New(os.Getenv("STREAMFORGE_API_KEY"),
	streamforge.WithBaseURL("https://your-streamforge-host"))

client.CreateQueue(ctx, streamforge.QueueConfig{Name: "emails", MaxAttempts: 5})
emails := client.Queue("emails")

// Producer
id, err := emails.Publish(ctx, map[string]string{"to": "ana@example.com"})

// Consumer: nil acknowledges, an error retries with backoff and finally
// dead-letters. Blocks until ctx is cancelled, then lets handlers finish.
err = emails.Consume(ctx, func(ctx context.Context, m *streamforge.Message) error {
	var job struct{ To string }
	if err := m.Decode(&job); err != nil {
		return err
	}
	return sendEmail(job.To)
}, streamforge.ConsumeOptions{Concurrency: 5})
```

`Consume` extends the visibility timeout of messages whose handler is still running, and recovers handler panics as failures.

Lower level: `Receive`, `Message.Ack`, `Message.Nack`, `Message.RetryAfter`, `Message.Extend`, `PublishBatch`, `Purge`, `Redrive`, `ListQueues`, `DeleteQueue`. API errors are `*streamforge.APIError`; use `streamforge.IsNotFound(err)` for 404s.

The client reads `STREAMFORGE_URL` when `WithBaseURL` is not given.

## Tests

From `sdk/go`: `go test ./...`. The tests start a real server with `bin/streamforge` (build it first with `./mvnw package` at the repository root), or with `STREAMFORGE_BIN`; without either they are skipped.

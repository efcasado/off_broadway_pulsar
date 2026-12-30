# Agent guidance

Guidance for coding agents working on off_broadway_pulsar. Follow [CONTRIBUTING.md](CONTRIBUTING.md)
for setup, checks and pull requests. Read [docs/architecture.md](docs/architecture.md) before
changing the producer.

## Design

Simpler is better. Look for code you can delete.

- Write idiomatic Elixir and OTP, with pattern matching and direct control flow. Prefer a little
  duplication to a premature abstraction.
- Fail fast. Validate options when the pipeline starts and trust them afterwards.
- Let it crash. Don't add a catch, retry, monitor or health check for a failure nobody has seen.
- Comment only what a reader who knows Elixir and OTP would otherwise get wrong.
- Leave consumer options to `Pulsar.Consumer`, which documents and validates them. Reject only the
  ones this producer has to set itself.
- Connections, reconnects, retries and dead-lettering belong in pulsar-elixir. If something is
  missing there, change it there.

## Rules to preserve

1. The application owns the client. The producer never starts or stops one.
2. Each stage owns its consumers through links. When either goes, so does the other.
3. A message is acknowledged through the worker that delivered it.
4. Permits are refilled as messages leave the buffer, not when they are acknowledged.
5. Consumers stay up while Broadway drains, and stop before the client does.

If a change would break one of these, say so in the pull request and update the architecture guide.

## Tests

- Use a unit test when the producer's callbacks are enough, and an integration test when the
  result depends on a broker.
- Test what a pipeline can observe, such as messages, acknowledgements and redeliveries.
- Wait for messages, monitors or telemetry rather than sleeping.
- Don't test what pulsar-elixir or Broadway already guarantees.
- Never run two managed `mix test` at once. They share the same containers and ports.

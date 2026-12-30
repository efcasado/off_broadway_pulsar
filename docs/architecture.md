# Architecture

Broadway supervises the stages of a pipeline, and pulsar-elixir supervises the workers that feed
them. This guide explains how the two fit together inside the producer stage.
For what surrounds it, read
[Broadway's architecture guide](https://hexdocs.pm/broadway/architecture.html) and
[pulsar-elixir's](https://hexdocs.pm/pulsar_elixir/architecture.html).

## Who owns what

```text
MyApp.Supervisor
├── Pulsar.Client                broker connections
└── MyApp.PulsarPipeline         Broadway
    ├── producer stage(s)        as many as the producer `:concurrency`
    │   └╌╌ consumer root(s)     one per topic, linked to the stage
    │       └── worker(s)        one per partition
    ├── processors
    └── batchers
```

The connection belongs to your application, which starts the client before the pipeline and so
stops it afterwards.

Each producer stage starts its own consumers and is linked to them. They use the client's
connections but are not in its supervision tree, so `Pulsar.Client.consumers/1` does not list them.
To stop them, stop the pipeline.

## How messages flow

Pulsar pushes messages and Broadway pulls them. The stage sits in between, with one buffer for all
its workers. Permits are counted for each worker.

1. Each worker grants the broker `:flow_initial` permits when it subscribes. The broker sends at
   most one message per permit, except that it always sends whole batches.
2. The worker forwards messages to the stage, which adds them to the buffer. Messages sent to a
   dead letter topic are not forwarded, but do use permits.
3. The stage hands messages to the processors as they ask for them.
4. Once the messages of a delivery have left the buffer, the stage counts their permits as used.
   When a worker has `:flow_threshold` permits or fewer left, the stage grants it another
   `:flow_refill`, plus whatever a batch took beyond the permits that were left.

Refills therefore follow the pace of the processors. If they fall behind, the broker stops sending.
Acknowledgements play no part in this.

Each worker can have up to `max(flow_initial, flow_threshold + flow_refill)` messages on their way
or in the buffer. Large batches can go well beyond that, because the broker sends a whole batch
even when only one permit is left. To estimate the total, multiply by the number of topics or
partitions and by the producer concurrency. A larger window holds more messages in memory. A
smaller one can limit throughput.

Messages are acknowledged through the worker that delivered them, so each `Broadway.Message`
carries that worker's pid.

## When something fails

Messages are delivered again only on persistent topics with a durable subscription, which is the
default.

| What happens | Result |
| --- | --- |
| The broker refuses a subscription, for example because another consumer holds it exclusively | The worker keeps trying, waiting up to about 30 seconds between attempts, and logs a warning if it lasts. Other topics and partitions carry on. |
| A worker crashes or loses its connection | pulsar-elixir replaces it. The stage drops the messages it had buffered from the old worker, and the broker delivers everything unacknowledged again. |
| A worker keeps crashing | Its consumer root eventually exits. The stage stops, and Broadway starts a new one with new consumers. |
| The stage crashes | Its consumers stop with it, and Broadway starts a new stage. |
| The client is not running when a stage starts | The stage raises. If the client does not come back, the failure climbs to your application's supervisor. |

Messages already in the pipeline when their worker is replaced can no longer be acknowledged. They
are processed, a warning is logged, and the broker delivers them again.

## Shutting down

1. Broadway tells each stage to drain. The stage stops granting permits but keeps its consumers,
   because messages still in the pipeline are acknowledged through them.
2. The processors and batchers finish the messages they already have.
3. Broadway stops the stage, which stops its consumers. Each one sends its remaining
   acknowledgements to the broker.
4. Your application stops the client.

Messages still in the buffer were never processed or acknowledged, so the broker delivers them again.

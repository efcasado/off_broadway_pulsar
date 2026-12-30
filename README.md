# Broadway Producer for Apache Pulsar

[![CI](https://github.com/efcasado/off_broadway_pulsar/actions/workflows/ci.yml/badge.svg)](https://github.com/efcasado/off_broadway_pulsar/actions/workflows/ci.yml)
[![Coverage Status](https://coveralls.io/repos/github/efcasado/off_broadway_pulsar/badge.svg?branch=main)](https://coveralls.io/github/efcasado/off_broadway_pulsar?branch=main)
[![Package Version](https://img.shields.io/hexpm/v/off_broadway_pulsar.svg)](https://hex.pm/packages/off_broadway_pulsar)
[![hexdocs.pm](https://img.shields.io/badge/hex-docs-purple.svg)](https://hexdocs.pm/off_broadway_pulsar/)

A [Broadway](https://github.com/dashbitco/broadway) producer for [Apache Pulsar](https://pulsar.apache.org/), built on top of [pulsar-elixir](https://github.com/efcasado/pulsar-elixir/).

## Installation

Add `:off_broadway_pulsar` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:off_broadway_pulsar, "~> 3.0.0"} # x-release-please-version
  ]
end
```

Upgrading from 2.x? See [Upgrading to 3.0](docs/upgrading_to_3.0.md).

## Quick Start

Supervise a `Pulsar.Client` alongside your pipeline — the producer attaches its consumers
to it, so the connection is shared by every producer stage and outlives any one of them:

```elixir
children = [
  {Pulsar.Client, host: "pulsar://localhost:6650"},
  MyApp.PulsarPipeline
]
```

Then, assuming Pulsar is running on `localhost:6650`:

```elixir
defmodule MyApp.PulsarPipeline do
  use Broadway

  def start_link(_opts) do
    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module: {OffBroadway.Pulsar.Producer,
          topics: ["persistent://public/default/my-topic"],
          subscription: "my-subscription"
        },
        concurrency: 1
      ],
      processors: [
        default: [concurrency: 10]
      ],
      batchers: [
        default: [
          batch_size: 100,
          batch_timeout: 1000
        ]
      ]
    )
  end

  @impl true
  def handle_message(_processor, message, _context) do
    IO.inspect(message.data, label: "Received")
    message
  end

  @impl true
  def handle_batch(_batcher, messages, _batch_info, _context) do
    IO.inspect(length(messages), label: "Batch size")
    messages
  end
end
```

The [producer documentation](https://hexdocs.pm/off_broadway_pulsar/OffBroadway.Pulsar.Producer.html#start_link/1)
lists every option and covers flow control, message metadata, failover callbacks, consumer
ownership and connecting to more than one cluster.

## Failed messages

By default, Pulsar does not redeliver a message that fails in the pipeline until its consumer
restarts. Set `:redelivery_interval`, in milliseconds, to retry it, and `:dead_letter_policy`
to divert it after a number of deliveries:

```elixir
module: {OffBroadway.Pulsar.Producer,
  topics: ["persistent://public/default/my-topic"],
  subscription: "my-subscription",
  consumer_opts: [
    redelivery_interval: 1_000,
    dead_letter_policy: [max_redelivery: 3]
  ]
}
```

Both apply to the whole producer batch the message came in, including messages that succeeded.
Set `batch_index_ack_enabled: true`, if your brokers support it, to leave those out.

`:consumer_opts` accepts the options of
[`Pulsar.Consumer`](https://hexdocs.pm/pulsar_elixir/Pulsar.Consumer.html), except those the
producer sets itself.

## Acknowledgements

Broadway acknowledges messages once they are processed, or once their batch is if the pipeline
has batchers. Each consumer buffers those acknowledgements and sends them after 100 broker
entries or 100 ms, whichever comes first. Set `ack_flush_interval_ms` in `:consumer_opts` to
change the wait, or `ack_buffer_size: 1` to send them immediately. An entry holds a whole
producer batch and, by default, is acknowledged once all its messages are.

If the connection is lost, buffered acknowledgements are dropped and those messages are
delivered again. Handle messages idempotently.

## Examples

The `examples/` directory contains self-contained, end-to-end scripts. With a local
Pulsar running (`make up`), run them with plain `elixir`:

- `examples/atproto.exs` — consumes the public [AT Protocol feed](https://github.com/bluesky-social/jetstream) over a websocket,
republishes every event to Pulsar, and computes live stream statistics (posting activity, languages, trending hashtags, most liked/reposted posts).

```sh
make up
elixir examples/atproto.exs
```

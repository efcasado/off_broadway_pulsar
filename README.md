# Broadway Producer for Apache Pulsar

[![CI](https://github.com/efcasado/off_broadway_pulsar/actions/workflows/ci.yml/badge.svg)](https://github.com/efcasado/off_broadway_pulsar/actions/workflows/ci.yml)
[![Coverage Status](https://coveralls.io/repos/github/efcasado/off_broadway_pulsar/badge.svg?branch=main)](https://coveralls.io/github/efcasado/off_broadway_pulsar?branch=main)
[![Package Version](https://img.shields.io/hexpm/v/off_broadway_pulsar.svg)](https://hex.pm/packages/off_broadway_pulsar)
[![hexdocs.pm](https://img.shields.io/badge/hex-docs-purple.svg)](https://hexdocs.pm/off_broadway_pulsar/)

A [Broadway](https://github.com/dashbitco/broadway) producer for
[Apache Pulsar](https://pulsar.apache.org/), built on top of
[pulsar-elixir](https://github.com/efcasado/pulsar-elixir/).

## Installation

Add `:off_broadway_pulsar` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:off_broadway_pulsar, "~> 3.0.1"} # x-release-please-version
  ]
end
```

Upgrading from 2.x? See the [upgrade guide](docs/upgrading_to_3.0.md).

## Usage

### In your application

Start a Pulsar client before your pipeline. Several pipelines can share it:

```elixir
children = [
  {Pulsar.Client, host: "pulsar://localhost:6650"},
  MyApp.Pipeline
]

Supervisor.start_link(children, strategy: :one_for_one)
```

Then use the producer in your pipeline:

```elixir
defmodule MyApp.Pipeline do
  use Broadway

  def start_link(_opts) do
    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module:
          {OffBroadway.Pulsar.Producer,
           topics: ["persistent://public/default/my-topic"],
           subscription: "my-subscription"},
        concurrency: 1
      ],
      processors: [default: [concurrency: 10]],
      batchers: [default: [batch_size: 100, batch_timeout: 1_000]]
    )
  end

  @impl true
  def handle_message(_processor, message, _context) do
    IO.puts("Received #{message.data} from #{message.metadata.topic}")
    message
  end

  @impl true
  def handle_batch(_batcher, messages, _batch_info, _context) do
    IO.puts("Processed #{length(messages)} messages")
    messages
  end
end
```

The [message metadata](https://hexdocs.pm/off_broadway_pulsar/OffBroadway.Pulsar.Producer.html#start_link/1-message-metadata)
also includes the key, properties, publish time and redelivery count.

### Configuration

| Option | Default | Description |
| --- | --- | --- |
| `:topics` | required | Topics to consume from |
| `:subscription` | required | Name of the subscription |
| `:client` | `:default` | Name of the `Pulsar.Client` to use |
| `:flow_initial` | `100` | Messages each consumer requests when it subscribes |
| `:flow_threshold` | `50` | Request more when this many or fewer are left. Must be lower than `:flow_initial` |
| `:flow_refill` | `50` | Messages to request each time |
| `:active_state_callback` | `nil` | `{module, function, args}` to call when a failover consumer becomes active or passive |
| `:consumer_opts` | `[]` | Options for the underlying consumers |

`:consumer_opts` takes most [`Pulsar.Consumer`](https://hexdocs.pm/pulsar_elixir/Pulsar.Consumer.html)
options. These are the ones you are most likely to need:

| Option | Default | Description |
| --- | --- | --- |
| `:subscription_type` | `:shared` | `:shared`, `:key_shared`, `:failover` or `:exclusive` |
| `:redelivery_interval` | none | How often to retry failed messages, in milliseconds. Without it, they are not retried until the consumer restarts |
| `:dead_letter_policy` | none | When to stop retrying. `[max_redelivery: 3]` moves a message to a dead letter topic after three deliveries |
| `:batch_index_ack_enabled` | `false` | Retry only the failed messages of a batch, not all of it. Your brokers must have `acknowledgmentAtBatchIndexLevelEnabled` on |
| `:ack_buffer_size` | `100` | Acknowledgements to collect before sending them. A batch counts as one, and `1` sends them right away |
| `:ack_flush_interval_ms` | `100` | How long to collect acknowledgements before sending them, in milliseconds |

Pulsar may deliver a message more than once, for example after a lost connection, so make sure
your pipeline can handle duplicates.

The [producer documentation](https://hexdocs.pm/off_broadway_pulsar/OffBroadway.Pulsar.Producer.html#start_link/1)
covers every option. The [architecture guide](docs/architecture.md) explains flow control, failures
and shutdown.

## Example

[`examples/atproto.exs`](https://github.com/efcasado/off_broadway_pulsar/blob/main/examples/atproto.exs)
publishes the public [AT Protocol feed](https://github.com/bluesky-social/jetstream) to Pulsar
and uses Broadway to keep live statistics, such as the most common languages and hashtags:

```sh
make up
elixir examples/atproto.exs
```

## Contributing

See [CONTRIBUTING.md](https://github.com/efcasado/off_broadway_pulsar/blob/main/CONTRIBUTING.md).

## License

[MIT](https://github.com/efcasado/off_broadway_pulsar/blob/main/LICENSE)

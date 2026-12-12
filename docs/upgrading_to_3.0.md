# Upgrading to 3.0

3.0 moves to [pulsar-elixir](https://github.com/efcasado/pulsar-elixir/) 4.0. The producer's own
options are unchanged, so a pipeline configured for 2.x starts as before.

Bump the dependency:

```elixir
{:off_broadway_pulsar, "~> 3.0"}
```

An application that also depends on `:pulsar` directly, for example to start its
`Pulsar.Client` or to run its own producers, has to move it to `~> 4.0` as well:

```elixir
{:pulsar, "~> 4.0", hex: :pulsar_elixir}
```

## Check your own use of pulsar-elixir

`Pulsar.Client`, and anything else you use pulsar-elixir for directly, follows its
[4.0 upgrade guide](https://hexdocs.pm/pulsar_elixir/upgrading_to_4.0.html). The options in
`:consumer_opts` go to `Pulsar.Consumer` as they are, so they follow 4.0 too. `:consumer_count`
was already rejected there.

## A refused subscription keeps the pipeline waiting

In 2.x, a subscription the broker refused, such as an exclusive subscription another consumer
holds, stopped its group, and the stage's health check restarted the stage. In 3.0 the worker
keeps asking, with waits of up to 30 seconds, and the stage stays up with nothing to consume
until the broker accepts it. A pipeline that relied on those restarts to notice the refusal
shows it as a growing backlog instead.

## Fixed, with nothing to change

- A pipeline reading a batching producer no longer stops. The broker sends whole batches while a
  consumer holds any permits, so a batch can spend more than are left. 2.x lost track of that
  and stopped refilling; with the default flow options it stopped after 200 messages. A refill
  now also grants what a batch overdrew, so it can be larger than `:flow_refill`.
- With `:batch_index_ack_enabled`, a Broadway batch holding several messages of one entry made
  the broker count some of them as acknowledged twice, so its count of unacknowledged messages
  fell too low. Topic stats under-reported it, and `maxUnackedMessagesPerConsumer` let the
  consumer hold more than it should. Each message is now counted once.

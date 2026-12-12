# Upgrading to 3.0

3.0 moves to [pulsar-elixir](https://github.com/efcasado/pulsar-elixir/) 4.0 and requires
Elixir 1.19 or later. The producer's own options are unchanged, so a pipeline configured for 2.x
starts as before.

Bump the dependency:

```elixir
{:off_broadway_pulsar, "~> 3.0"}
```

An application that also depends on `:pulsar` directly, for example to start its
`Pulsar.Client` or to run its own producers, has to move it to 4.0 as well:

```elixir
{:pulsar, "~> 4.0", hex: :pulsar_elixir}
```

## Check your own use of pulsar-elixir

`Pulsar.Client`, and anything else you use pulsar-elixir for directly, follows its
[4.0 upgrade guide](https://hexdocs.pm/pulsar_elixir/upgrading_to_4-0.html). The options in
`:consumer_opts` go to `Pulsar.Consumer` as they are, so they follow 4.0 too. The producer runs
classic consumers, so it rejects `:consumer_type`, as it already rejected `:consumer_count`.

## A refused subscription no longer takes the pipeline down

In 2.x, a subscription the broker refused crashed its worker, and the restarts climbed until they
took the pipeline down. In 3.0 the worker keeps asking, waiting up to 30 seconds between
attempts, and consumes once the broker accepts it. Its topic or partition consumes nothing
meanwhile, and the rest of the pipeline carries on.

This covers every refusal: an exclusive subscription another consumer holds, but also a missing
authorization, a topic that does not exist, or an incompatible schema. A misconfigured pipeline
that went down soon after starting in 2.x now stays up and consumes nothing. Each attempt logs a
line ending in `retrying in <wait>ms`, as a warning once the waits reach two seconds: `Consumer
for <topic> cannot subscribe to <subscription>` for a refused subscription, or `Topology
metadata discovery for <topic> failed` when the broker refuses to look up the topic, as it
usually does a missing authorization. Watch for these: the subscription's backlog shows nothing
when another consumer holds it.

A standby pipeline that waits for an exclusive subscription now takes it over at its next
attempt after it is released, roughly 30 seconds later at most. A `:failover` subscription lets the broker switch consumers instead.

## Fixed, with nothing to change

- A pipeline reading a batching producer no longer stops. The broker sends whole batches while a
  consumer holds any permits, so a batch can spend more than are left. 2.x lost track of that and
  stopped refilling once a batch overdrew the window by `:flow_refill` or more; with the
  default flow options and batches of 100, it stopped after 200 messages. A refill now also
  grants what a batch overdrew, so it can be larger than `:flow_refill`.
- With `:batch_index_ack_enabled`, acknowledging several messages of one entry together, as a
  batcher or a processor handed several at once does, made the broker count some of them as
  acknowledged twice, so its count of unacknowledged messages
  fell too low. Topic stats under-reported it, and `maxUnackedMessagesPerConsumer` let the
  consumer hold more than it should. Each message is now counted once.

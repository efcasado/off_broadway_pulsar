defmodule OffBroadway.Pulsar.Producer do
  @moduledoc """
  A Broadway producer for Apache Pulsar.

  This producer receives messages from Pulsar topics and forwards them to the
  Broadway pipeline. It implements flow control using Pulsar's permit window
  mechanism, which proactively requests batches of messages rather than
  requesting per-message.

  The connection belongs to your application: supervise a `Pulsar.Client` and this
  producer attaches its consumers to it.

  Each producer stage owns the consumers it starts. See "Consumer ownership" in
  `start_link/1`.

  See `start_link/1` for detailed configuration options.
  """

  @behaviour Broadway.Producer

  use GenStage

  alias Broadway.Message
  alias OffBroadway.Pulsar.Consumer, as: Callback
  alias Pulsar.Consumer.Options

  require Logger

  # Keys the producer sets on every consumer it starts. A value given here would be silently
  # discarded by the merge below, or would break the producer's own flow accounting.
  @reserved_consumer_opts [
    client: "it comes from the producer's own :client",
    topic: "it comes from the producer's :topics",
    subscription_name: "it comes from the producer's :subscription",
    callback_module: "the producer supplies its own callback module",
    init_args: "the producer supplies its own init args",
    name: "consumer names are generated per producer stage",
    consumer_count: "use Broadway's producer: [concurrency: N]",
    consumer_type: "the producer runs classic consumers",
    flow_policy: "the producer grants refills itself",
    flow_initial: "use the producer's own :flow_initial",
    flow_threshold: "use the producer's own :flow_threshold",
    flow_refill: "use the producer's own :flow_refill"
  ]

  @reserved_keys_doc @reserved_consumer_opts |> Keyword.keys() |> Enum.map_join(", ", &"`#{inspect(&1)}`")

  @opts_schema [
    client: [
      type: :atom,
      default: :default,
      doc: """
      Name of the `Pulsar.Client` to attach to. The client must already be running; see
      "Starting a client" below.
      """
    ],
    topics: [
      type: {:custom, __MODULE__, :validate_topics, []},
      required: true,
      doc: """
      The Pulsar topics to consume from, as a non-empty list of strings. One consumer is
      started per topic.
      """
    ],
    subscription: [
      type: :string,
      required: true,
      doc: "The subscription name."
    ],
    active_state_callback: [
      type: {:or, [:mfa, {:in, [nil]}]},
      default: nil,
      doc: """
      A `{module, function, extra_args}` tuple that receives active/passive state changes for
      Failover consumers. `nil` disables it. See "Failover Active State" below.
      """
    ],
    consumer_opts: [
      type: :keyword_list,
      default: [subscription_type: :shared],
      doc: """
      Options forwarded to `Pulsar.Consumer.start_link/1`, applied to every topic. They are
      documented and validated by `Pulsar.Consumer`, which rejects unknown keys and applies its
      own defaults to whatever is left out — including `subscription_type: :shared`.

      The keys the producer sets itself are rejected here: #{@reserved_keys_doc}. Use
      `producer: [concurrency: N]` for the consumer count and the `:flow_*` options above for
      flow control.

      `:batch_index_ack_enabled` is worth enabling for Broadway, which routinely completes
      messages from one batch out of order: without it a failed message takes its whole entry
      back, and the siblings Broadway already handled are delivered again. It needs
      `acknowledgmentAtBatchIndexLevelEnabled` on the broker, which is the Pulsar 4.2 default.

      A nacked message is redelivered only when `:redelivery_interval` is set. Left unset, a
      message the pipeline fails is not retried.
      """
    ],
    flow_initial: [
      type: :pos_integer,
      default: 100,
      doc: "Permits each consumer grants when it subscribes."
    ],
    flow_threshold: [
      type: :pos_integer,
      default: 50,
      doc: "Refill once outstanding permits reach this level. Must be less than `:flow_initial`."
    ],
    flow_refill: [
      type: :pos_integer,
      default: 50,
      doc: "Permits granted by each refill, on top of any a batch overdrew."
    ]
  ]

  # A worker that exits normally is not replaced, leaving its group up with nothing consuming.
  @health_check_interval_ms 5_000

  # CommandFlow's permits are a uint32 on the wire, but the broker reads them as a Java int.
  @max_permits 2_147_483_647

  @doc """
  Starts an `OffBroadway.Pulsar` producer process linked to the current
  process.

  ## Configuration

  #{NimbleOptions.docs(@opts_schema)}

  Options are validated in `c:Broadway.Producer.prepare_for_start/2`, which runs before any
  stage starts, so `Broadway.start_link/2` raises the configuration error itself rather than
  each stage crash-looping under its supervisor. They are validated again in
  `c:GenStage.init/1`, which also covers starting this producer outside a Broadway pipeline.

  The client is checked per stage instead, since a stage that restarts has to find it again.

  ## Flow Control

  Each topic or partition consumer has its own Pulsar permit window. Broadway demand and the
  message buffer are shared by all consumers owned by one producer stage, so deliveries that
  arrive ahead of demand wait in that buffer.

  Each consumer grants `:flow_initial` permits when it subscribes. Permits are charged when
  messages leave the buffer for the processors, not when they are acknowledged. When the
  remaining permits reach `:flow_threshold`, the producer grants another `:flow_refill` permits.

  The broker sends a whole batch while a consumer holds any permits, so a batch can spend more
  than are left. The next refill then also grants what the batch overdrew.

  The target window per consumer is `max(flow_initial, flow_threshold + flow_refill)`. The broker
  can overshoot it by several batched entries sent against its last permits. Account for every
  topic or partition
  consumer and every producer stage when estimating total read-ahead. Larger windows reduce
  refill overhead but increase buffered and unacknowledged messages; smaller windows may limit
  throughput.

  ## Consumer ownership

  Each producer stage starts one linked consumer root per topic. Pulsar supervises the
  partition groups and workers below each root; Broadway supervises the stage. A root exit
  makes Broadway restart the stage and recreate all of its roots, while stopping the stage
  stops its linked roots. Retryable worker failures remain local to the Pulsar topology.

  Consumer roots use the client's broker infrastructure but are not children of its consumer
  `DynamicSupervisor`. Consequently, `Pulsar.Client.consumers/1` does not list them. The stage
  owns them by pid, so replacing the client's consumer Registry does not affect them, although
  their former names no longer resolve. Stop the Broadway pipeline to stop them permanently.

  A subscription the broker refuses, such as an exclusive one another consumer holds, leaves that
  topic or partition with nothing to consume while the rest of the stage carries on. Pulsar keeps
  asking, waiting up to 30 seconds between attempts, and logs each refusal. The stage consumes
  once the broker accepts it. A worker that exits normally is not
  replaced, leaving its group alive with nothing consuming. The stage detects this and restarts
  instead of remaining healthy with nothing to consume.

  A worker that is replaced is not one of those cases. The replacement registers under a new
  pid and the broker returns whatever the old worker left unacknowledged to it, so messages
  still in the pipeline under the old pid are dropped when they come to be acknowledged.

  ## Message Metadata

  Each `Broadway.Message` carries the following `:metadata`:

  - `:message_id` - Opaque id the acknowledger acks with. A *list* for a chunked message
  - `:message_id_string` - The id as Pulsar prints it (`ledgerId:entryId:partition`, plus the
    batch index when batched), for logging and correlation
  - `:topic` - The resolved topic; the concrete partition for a partitioned topic
  - `:base_topic` - The configured topic. Equal to `:topic` unless the topic is partitioned
  - `:partition` - The partition index, or `nil` when the topic is not partitioned
  - `:subscription` - The Pulsar subscription name
  - `:key` - The partition key, or `nil`
  - `:ordering_key` - The ordering key, or `nil`
  - `:properties` - User properties, as a map
  - `:producer_name` - The producer that published the message
  - `:publish_time` - Broker publish timestamp, in milliseconds since the epoch
  - `:event_time` - Application-set event time, or `nil` when unset
  - `:redelivery_count` - How many times the broker has redelivered the message
  - `:raw` - The underlying protocol structs, as a map of `:command`, `:metadata`,
    `:single_metadata` and `:broker_metadata`. Its shape is unstable and follows the wire
    protocol

  These normalized fields are consistent for individual, batched and chunked messages.

  Two kinds of message never reach the pipeline: an incomplete chunked message, whose
  payload is a fragment, and one that failed validation. Both are logged, acknowledged
  and dropped.

  ## Failover Active State

  Consumers using a `:failover` subscription report broker-provided active and
  passive state changes through the optional `:active_state_callback`. Configure
  the callback as a `{module, function, extra_args}` tuple. It is invoked as
  `apply(module, function, [metadata | extra_args])`, where `metadata` contains:

  - `:active_state` - Either `:active` or `:passive`
  - `:topic` - The topic, or individual partition topic, whose state changed
  - `:subscription` - The Pulsar subscription name
  - `:consumer_pid` - The underlying Pulsar consumer process

  The callback runs synchronously in the underlying Pulsar consumer and should
  return promptly. Exceptions raised by the callback propagate and crash the
  consumer. Reports are best-effort state observations: the same state may be
  reported more than once, and consumer termination does not guarantee a final
  `:passive` report. Treat reports idempotently and monitor `:consumer_pid` if
  local work must stop when the consumer exits.

  This signal is scoped to an individual topic or partition. It is not a
  distributed lock or fencing mechanism, and it does not mean messages already
  delivered to Broadway have finished processing.

  With Broadway producer concurrency greater than one, multiple underlying
  consumers can report different states for the same topic and subscription at
  the same time. Track concurrent ownership observations by `:consumer_pid`, not
  by topic alone.

  ## Starting a client

  Supervise the client above the pipeline, so the connection outlives any one producer
  stage and is shared by all of them:

      children = [
        {Pulsar.Client, host: "pulsar://localhost:6650"},
        MyApp.PulsarPipeline
      ]

      producer: [
        module: {OffBroadway.Pulsar.Producer,
          topics: ["topic-a", "topic-b"],
          subscription: "my-subscription"
        }
      ]

  Name the client to run more than one, or to consume from more than one cluster:

      children = [
        {Pulsar.Client, name: :analytics, host: "pulsar://analytics:6650"},
        MyApp.AnalyticsPipeline
      ]

      producer: [
        module: {OffBroadway.Pulsar.Producer,
          client: :analytics,
          topics: ["my-topic"],
          subscription: "my-subscription"
        }
      ]
  """
  def start_link(opts) do
    GenStage.start_link(__MODULE__, opts)
  end

  # No children of its own: the consumers belong to the stages that feed on them, not to the
  # pipeline.
  @impl Broadway.Producer
  def prepare_for_start(_module, broadway_opts) do
    {_producer_module, producer_opts} = broadway_opts[:producer][:module]

    validate_options!(producer_opts)

    {[], broadway_opts}
  end

  @impl GenStage
  def init(opts) do
    opts = validate_options!(opts)

    topics = Keyword.fetch!(opts, :topics)
    subscription = Keyword.fetch!(opts, :subscription)
    client = Keyword.fetch!(opts, :client)

    active_state_callback = Keyword.fetch!(opts, :active_state_callback)

    ensure_client_running!(client)

    flow_initial = Keyword.fetch!(opts, :flow_initial)
    flow_threshold = Keyword.fetch!(opts, :flow_threshold)
    flow_refill = Keyword.fetch!(opts, :flow_refill)

    # Each worker grants its own initial window on subscribe, so restarts and
    # late-discovered partitions come back with permits rather than waiting to be given
    # any. Refills are this producer's, driven by what Broadway takes.
    consumer_opts_base =
      opts
      |> Keyword.fetch!(:consumer_opts)
      |> Keyword.merge(
        client: client,
        flow_initial: flow_initial,
        flow_policy: {Callback, :report_permits, [self()]}
      )

    # One linked root per topic; unique names also separate concurrent producer stages.
    consumer_roots =
      Map.new(topics, fn topic ->
        unique_name = "#{topic}-#{subscription}-#{System.unique_integer([:positive])}"

        topic_opts =
          Keyword.merge(consumer_opts_base,
            topic: topic,
            subscription_name: subscription,
            callback_module: Callback,
            name: unique_name,
            init_args: [self(), active_state_callback]
          )

        root = start_consumer!(topic_opts)
        {root, {topic, Process.monitor(root)}}
      end)

    state = %{
      # consumer_pid => {topic, outstanding_permits}, populated via :consumer_ready.
      # Permits belong to a worker instance, so the worker is the key; the topic only
      # rides along for logging.
      consumers: %{},
      # root pid => {topic, monitor_ref}
      consumer_roots: consumer_roots,
      demand: 0,
      # An ordered mix of {:message, %Pulsar.Message{}, consumer_pid, context} and
      # {:permits, consumer_pid, consumed} markers. See take_dispatchable/3.
      buffer: :queue.new(),
      flow_initial: flow_initial,
      flow_threshold: flow_threshold,
      flow_refill: flow_refill,
      draining: false
    }

    schedule_health_check()

    {:producer, state}
  end

  @impl GenStage
  def handle_demand(incoming_demand, state) do
    new_demand = state.demand + incoming_demand
    Logger.debug("Received demand #{incoming_demand}, total demand: #{new_demand}, buffer: #{:queue.len(state.buffer)}")
    dispatch_messages(%{state | demand: new_demand})
  end

  @impl GenStage
  def handle_info({:consumer_ready, consumer_pid, %{topic: topic}}, state) do
    Logger.debug("Consumer #{inspect(consumer_pid)} is ready for topic #{topic} with #{state.flow_initial} permits")

    Process.monitor(consumer_pid)
    consumers = Map.put(state.consumers, consumer_pid, {topic, state.flow_initial})

    {:noreply, [], %{state | consumers: consumers}}
  end

  def handle_info({:pulsar_message, message_info, consumer_pid, context}, state) do
    new_buffer = :queue.in({:message, message_info, consumer_pid, context}, state.buffer)
    Logger.debug("Message arrived, buffer size: #{:queue.len(new_buffer)}")

    dispatch_messages(%{state | buffer: new_buffer})
  end

  def handle_info({:permits_consumed, consumer_pid, consumed}, state) do
    buffer = :queue.in({:permits, consumer_pid, consumed}, state.buffer)
    dispatch_messages(%{state | buffer: buffer})
  end

  def handle_info({:DOWN, monitor_ref, :process, pid, reason}, state) do
    case state.consumer_roots do
      %{^pid => {topic, ^monitor_ref}} ->
        Logger.error("Consumer root for #{topic} exited: #{inspect(reason)}; stopping")

        {:stop, {:shutdown, {:consumer_gone, topic}}, state}

      _worker_or_unknown ->
        forget_consumer(pid, state)
    end
  end

  # A group that loses its last worker while draining would otherwise stop a stage that is
  # already shutting down, abandoning the messages Broadway is still finishing.
  def handle_info(:check_consumers, %{draining: true} = state), do: {:noreply, [], state}

  def handle_info(:check_consumers, state) do
    case check_consumers(state) do
      :ok ->
        schedule_health_check()
        {:noreply, [], state}

      {:stopped, topic} ->
        Logger.error("Consumer for #{topic} has a group with no worker left; stopping")

        {:stop, {:shutdown, {:consumer_stopped, topic}}, state}
    end
  end

  def handle_info(message, state) do
    Logger.warning("Producer received an unexpected message: #{inspect(message)}")

    {:noreply, [], state}
  end

  # The consumers themselves stay up: the messages Broadway is draining acknowledge through the
  # worker that delivered them, and would be redelivered if it went away first.
  @impl Broadway.Producer
  def prepare_for_draining(state) do
    {:noreply, [], %{state | draining: true}}
  end

  @impl GenStage
  def terminate(_reason, state) do
    Enum.each(state.consumer_roots, fn {root, _metadata} ->
      Pulsar.Consumer.stop(root)
    end)
  end

  defp forget_consumer(consumer_pid, state) do
    # Entries from a dead worker can no longer be acknowledged; discard them and
    # their permit markers.
    buffer =
      :queue.filter(
        fn
          {:message, _msg, ^consumer_pid, _context} -> false
          {:permits, ^consumer_pid, _consumed} -> false
          _entry -> true
        end,
        state.buffer
      )

    {:noreply, [],
     %{
       state
       | consumers: Map.delete(state.consumers, consumer_pid),
         buffer: buffer
     }}
  end

  defp dispatch_messages(%{buffer: buffer, demand: demand} = state) do
    {taken, remaining} = take_dispatchable(buffer, demand)
    broadway_messages = for {:message, msg, pid, context} <- taken, do: wrap_message(msg, pid, context)

    Logger.debug("Dispatching #{length(broadway_messages)} messages, #{:queue.len(remaining)} remaining in buffer")

    state = charge_permits(%{state | buffer: remaining, demand: demand - length(broadway_messages)}, taken)

    {:noreply, broadway_messages, state}
  end

  # Permit markers follow all messages from the same broker delivery. Charge the delivery
  # only after those messages leave the buffer; a leading marker represents a delivery
  # that produced no Broadway messages.
  defp take_dispatchable(buffer, demand, taken \\ []) do
    case :queue.out(buffer) do
      {:empty, buffer} ->
        {Enum.reverse(taken), buffer}

      {{:value, {:permits, _, _} = marker}, rest} ->
        take_dispatchable(rest, demand, [marker | taken])

      {{:value, {:message, _, _, _} = message}, rest} when demand > 0 ->
        take_dispatchable(rest, demand - 1, [message | taken])

      {{:value, entry}, rest} ->
        {Enum.reverse(taken), :queue.in_r(entry, rest)}
    end
  end

  defp charge_permits(state, taken) do
    Enum.reduce(taken, state, fn
      {:permits, pid, consumed}, acc -> charge_consumer(acc, pid, consumed)
      {:message, _, _, _}, acc -> acc
    end)
  end

  # Only the charged window can cross the refill threshold; send_flow/2 is synchronous.
  # The broker sends whole entries while it holds any permits, so a batch can take the count
  # below zero, as it does the broker's.
  defp charge_consumer(state, pid, consumed) do
    case state.consumers do
      %{^pid => {topic, outstanding}} ->
        outstanding = outstanding - consumed
        state = %{state | consumers: Map.put(state.consumers, pid, {topic, outstanding})}

        if outstanding <= state.flow_threshold and not state.draining do
          refill_consumer(state, pid, topic, outstanding)
        else
          state
        end

      _ ->
        state
    end
  end

  defp wrap_message(%Pulsar.Message{} = pulsar_message, consumer, context) do
    %Message{
      data: pulsar_message.payload,
      metadata: %{
        message_id: pulsar_message.message_id,
        message_id_string: Pulsar.Message.message_id_string(pulsar_message),
        topic: context.topic,
        base_topic: context.base_topic,
        partition: context.partition,
        subscription: context.subscription_name,
        key: Pulsar.Message.key(pulsar_message),
        ordering_key: Pulsar.Message.ordering_key(pulsar_message),
        properties: Pulsar.Message.properties(pulsar_message),
        producer_name: Pulsar.Message.producer_name(pulsar_message),
        publish_time: Pulsar.Message.publish_time(pulsar_message),
        event_time: Pulsar.Message.event_time(pulsar_message),
        redelivery_count: Pulsar.Message.redelivery_count(pulsar_message),
        raw: pulsar_message.raw
      },
      acknowledger: {OffBroadway.Pulsar.Acknowledger, %{consumer: consumer}, pulsar_message.message_id}
    }
  end

  defp refill_consumer(state, pid, topic, outstanding) do
    permits = min(state.flow_refill - min(outstanding, 0), @max_permits)

    case Pulsar.Consumer.send_flow(pid, permits) do
      :ok ->
        new_outstanding = outstanding + permits

        Logger.debug(
          "Refilled flow window for #{topic}: #{permits} permits " <>
            "(outstanding: #{outstanding} → #{new_outstanding})"
        )

        %{state | consumers: Map.put(state.consumers, pid, {topic, new_outstanding})}

      {:error, reason} ->
        # A timed-out call may still grant the permits, so retrying can over-credit the worker.
        Logger.error("Failed to refill flow window for #{topic}: #{inspect(reason)}")
        state
    end
  end

  defp schedule_health_check, do: Process.send_after(self(), :check_consumers, @health_check_interval_ms)

  defp check_consumers(state) do
    Enum.reduce_while(state.consumer_roots, :ok, fn {root, {topic, _monitor_ref}}, :ok ->
      if stopped_group?(root), do: {:halt, {:stopped, topic}}, else: {:cont, :ok}
    end)
  end

  defp stopped_group?(root) do
    root
    |> Supervisor.which_children()
    |> Enum.any?(fn
      {{:topic, :non_partitioned}, group, :supervisor, _modules} -> group_stopped?(group)
      {{:partition, _index}, group, :supervisor, _modules} -> group_stopped?(group)
      _child -> false
    end)
  catch
    # Root exits are reported by its monitor.
    :exit, _reason -> false
  end

  defp group_stopped?(:undefined), do: true
  defp group_stopped?(group) when is_pid(group), do: no_live_worker?(group)
  defp group_stopped?(_restarting), do: false

  # A group the client has not populated yet reports no children at all.
  defp no_live_worker?(group) do
    case Supervisor.which_children(group) do
      [] -> false
      workers -> Enum.all?(workers, &match?({_id, :undefined, _type, _modules}, &1))
    end
  end

  defp start_consumer!(opts) do
    case Pulsar.Consumer.start_link(opts) do
      {:ok, consumer} ->
        consumer

      other ->
        raise "failed to start Pulsar consumer for #{Keyword.fetch!(opts, :topic)}: #{inspect(other)}"
    end
  end

  defp ensure_client_running!(client) when is_atom(client) do
    if is_nil(Process.whereis(client)) do
      raise ArgumentError, """
      Pulsar client #{inspect(client)} is not running. Supervise it above the pipeline:

          children = [
            {Pulsar.Client, name: #{inspect(client)}, host: "pulsar://localhost:6650"},
            MyApp.PulsarPipeline
          ]
      """
    end
  end

  defp validate_options!(opts) do
    # Broadway injects :broadway (pipeline name and stage index) into the producer's options.
    {_broadway, opts} = Keyword.pop(opts, :broadway)

    opts =
      case NimbleOptions.validate(opts, @opts_schema) do
        {:ok, opts} -> opts
        {:error, error} -> raise ArgumentError, Exception.message(error)
      end

    flow_initial = Keyword.fetch!(opts, :flow_initial)
    flow_threshold = Keyword.fetch!(opts, :flow_threshold)

    flow_refill = Keyword.fetch!(opts, :flow_refill)

    if flow_threshold >= flow_initial do
      raise ArgumentError,
            "flow_threshold (#{flow_threshold}) must be less than flow_initial (#{flow_initial})"
    end

    # The broker would wrap a larger window round to a negative count, and send nothing.
    if flow_initial > @max_permits or flow_threshold + flow_refill > @max_permits do
      raise ArgumentError,
            "flow_initial (#{flow_initial}) and flow_threshold + flow_refill " <>
              "(#{flow_threshold + flow_refill}) must each be at most #{@max_permits}, " <>
              "the most permits the broker holds"
    end

    consumer_opts = Keyword.fetch!(opts, :consumer_opts)

    Enum.each(@reserved_consumer_opts, fn {key, reason} ->
      if Keyword.has_key?(consumer_opts, key) do
        raise ArgumentError, "invalid value for :consumer_opts: #{inspect(key)} cannot be set here, #{reason}"
      end
    end)

    try do
      Options.validate!(
        Keyword.merge(
          [topic: "validation", subscription_name: "validation", callback_module: Callback],
          consumer_opts
        )
      )
    rescue
      error in NimbleOptions.ValidationError ->
        reraise ArgumentError, Exception.message(error), __STACKTRACE__
    end

    opts
  end

  # An empty list would leave the stage running with nothing to consume, so it is rejected
  # here rather than by the {:list, :string} type.
  @doc false
  @spec validate_topics(term()) :: {:ok, [String.t()]} | {:error, String.t()}
  def validate_topics([_ | _] = topics) do
    if Enum.all?(topics, &is_binary/1),
      do: {:ok, topics},
      else: {:error, "expected a non-empty list of topic names, got: #{inspect(topics)}"}
  end

  def validate_topics(other) do
    {:error, "expected a non-empty list of topic names, got: #{inspect(other)}"}
  end
end

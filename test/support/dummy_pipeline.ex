defmodule OffBroadwayPulsar.Test.Support.DummyPipeline do
  @moduledoc false
  use Broadway

  def start_link(opts) do
    test_pid = Keyword.fetch!(opts, :test_pid)
    subscription = Keyword.get(opts, :subscription, "test-subscription")
    consumer_opts = Keyword.get(opts, :consumer_opts, initial_position: :earliest)
    handler = Keyword.get(opts, :handler, :default)
    name = Keyword.get(opts, :name, __MODULE__)
    producer_concurrency = Keyword.get(opts, :producer_concurrency, 1)
    processor_concurrency = Keyword.get(opts, :processor_concurrency, 1)

    topics = Keyword.get(opts, :topics, ["persistent://public/default/test-topic"])

    producer_config =
      [subscription: subscription, consumer_opts: consumer_opts, topics: topics]
      |> maybe_put(opts, :client)
      |> maybe_put(opts, :flow_initial)
      |> maybe_put(opts, :flow_threshold)
      |> maybe_put(opts, :flow_refill)
      |> maybe_put(opts, :active_state_callback)

    # A batcher acknowledges its whole batch at once. A processor acknowledges whatever it was
    # handed together, which here is usually one message.
    batchers =
      case Keyword.fetch(opts, :batch_size) do
        {:ok, batch_size} -> [batchers: [default: [batch_size: batch_size, batch_timeout: 60_000]]]
        :error -> []
      end

    Broadway.start_link(
      __MODULE__,
      [
        name: name,
        producer: [
          module: {OffBroadway.Pulsar.Producer, producer_config},
          concurrency: producer_concurrency
        ],
        processors: [
          default: [concurrency: processor_concurrency]
        ],
        context: %{test_pid: test_pid, handler: handler}
      ] ++ batchers
    )
  end

  defp maybe_put(config, opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, value} -> Keyword.put(config, key, value)
      :error -> config
    end
  end

  @impl true
  def handle_batch(_batcher, messages, _batch_info, context) do
    send(context.test_pid, {:batch_handled, Enum.map(messages, & &1.data)})
    messages
  end

  @impl true
  def handle_message(processor, message, context) do
    case context.handler do
      :nack ->
        send(context.test_pid, {:message_handled, message})
        Broadway.Message.failed(message, "intentional failure")

      handler when is_function(handler, 2) ->
        handler.(message, context)

      _ ->
        send(context.test_pid, {:message_handled, message, processor})
        message
    end
  end
end

defmodule OffBroadway.Pulsar.Options do
  @moduledoc false

  alias OffBroadway.Pulsar.Consumer, as: Callback
  alias Pulsar.Consumer.Options, as: ConsumerOptions

  # Keys the producer sets on every consumer it starts. A value given here would be silently
  # overwritten by the producer, or would break the producer's own flow accounting.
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
      default: [],
      doc: """
      Options forwarded to `Pulsar.Consumer.start_link/1`, applied to every topic. They are
      documented and validated by `Pulsar.Consumer`, which rejects unknown keys and applies its
      own defaults to whatever is left out — including `subscription_type: :shared`.

      The keys the producer sets itself are rejected here: #{@reserved_keys_doc}. Use
      `producer: [concurrency: N]` for the consumer count and the producer's own `:flow_*`
      options for flow control.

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

  def docs, do: NimbleOptions.docs(@opts_schema)

  @doc """
  Validates the producer's options and fills in the defaults.
  """
  def validate!(opts) do
    opts = NimbleOptions.validate!(opts, @opts_schema)

    if opts[:flow_threshold] >= opts[:flow_initial] do
      raise ArgumentError,
            "flow_threshold (#{opts[:flow_threshold]}) must be less than flow_initial (#{opts[:flow_initial]})"
    end

    validate_consumer_opts!(opts[:consumer_opts])

    opts
  end

  defp validate_consumer_opts!(consumer_opts) do
    for {key, reason} <- @reserved_consumer_opts, Keyword.has_key?(consumer_opts, key) do
      raise ArgumentError, "invalid value for :consumer_opts: #{inspect(key)} cannot be set here, #{reason}"
    end

    ConsumerOptions.validate!(
      Keyword.merge(
        [topic: "validation", subscription_name: "validation", callback_module: Callback],
        consumer_opts
      )
    )
  end

  # An empty list would leave the stage running with nothing to consume, so it is rejected
  # here rather than by the {:list, :string} type.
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

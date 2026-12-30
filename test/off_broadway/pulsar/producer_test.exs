defmodule OffBroadway.Pulsar.ProducerTest do
  use ExUnit.Case, async: true

  alias Broadway.Message
  alias NimbleOptions.ValidationError
  alias OffBroadway.Pulsar.Producer
  alias OffBroadwayPulsar.Test.Support.StubConsumer

  @context %{
    topic: "topic",
    base_topic: "topic",
    partition: nil,
    subscription_name: "sub",
    subscription_type: :shared,
    consumer_name: "topic-sub-0"
  }

  @message %Pulsar.Message{
    payload: "ok",
    message_id: %{ledgerId: 1, entryId: 2, partition: -1, batch_index: -1},
    raw: %{command: %{redelivery_count: 0}}
  }

  describe "init/1" do
    test "raises a helpful error when the client is not running" do
      assert_raise ArgumentError, ~r/Pulsar client :no_such_client is not running/, fn ->
        Producer.init(topics: ["t"], subscription: "s", client: :no_such_client)
      end
    end
  end

  describe "prepare_for_start/2" do
    defp broadway_opts(producer_opts) do
      [
        name: __MODULE__.Pipeline,
        producer: [module: {Producer, producer_opts}, concurrency: 1],
        processors: [default: [concurrency: 1]]
      ]
    end

    defp prepare(producer_opts), do: Producer.prepare_for_start(__MODULE__, broadway_opts(producer_opts))

    test "fills in the defaults of the producer's options and starts no children" do
      assert {[], opts} = prepare(topics: ["t"], subscription: "s")

      assert {Producer, producer_opts} = opts[:producer][:module]

      assert Enum.sort(producer_opts) == [
               active_state_callback: nil,
               client: :default,
               consumer_opts: [],
               flow_initial: 100,
               flow_refill: 50,
               flow_threshold: 50,
               subscription: "s",
               topics: ["t"]
             ]
    end

    test "raises when a required option is missing" do
      assert_raise ValidationError, ~r/required :topics option not found/, fn -> prepare(subscription: "s") end
      assert_raise ValidationError, ~r/required :subscription option not found/, fn -> prepare(topics: ["t"]) end
    end

    test "raises when :topics is not a non-empty list of strings" do
      assert_raise ValidationError, ~r/expected a non-empty list of topic names, got: \[\]/, fn ->
        prepare(topics: [], subscription: "s")
      end

      assert_raise ValidationError, ~r/expected a non-empty list of topic names, got: "t"/, fn ->
        prepare(topics: "t", subscription: "s")
      end
    end

    test "raises on an option of the wrong type" do
      assert_raise ValidationError, ~r/invalid value for :flow_initial option/, fn ->
        prepare(topics: ["t"], subscription: "s", flow_initial: "100")
      end

      assert_raise ValidationError, ~r/invalid value for :active_state_callback option/, fn ->
        prepare(topics: ["t"], subscription: "s", active_state_callback: {SomeModule, :handle})
      end
    end

    test "accepts an explicit nil :active_state_callback, as when it comes from application env" do
      assert {[], _opts} = prepare(topics: ["t"], subscription: "s", active_state_callback: nil)
    end

    test "raises on a :consumer_opts key the producer sets itself" do
      assert_raise ArgumentError, ~r/:consumer_count cannot be set here.+concurrency: N/, fn ->
        prepare(topics: ["t"], subscription: "s", consumer_opts: [consumer_count: 4])
      end

      assert_raise ArgumentError, ~r/:flow_initial cannot be set here/, fn ->
        prepare(topics: ["t"], subscription: "s", consumer_opts: [flow_initial: 10])
      end

      assert_raise ArgumentError, ~r/:consumer_type cannot be set here.+classic consumers/, fn ->
        prepare(topics: ["t"], subscription: "s", consumer_opts: [consumer_type: :stream])
      end
    end

    test "raises on an invalid nested :consumer_opts value" do
      assert_raise ValidationError, ~r/invalid value for :subscription_type option/, fn ->
        prepare(topics: ["t"], subscription: "s", consumer_opts: [subscription_type: :Shared])
      end
    end

    test "raises when the flow threshold is not less than the initial window" do
      assert_raise ArgumentError, ~r/flow_threshold \(10\) must be less than flow_initial \(10\)/, fn ->
        prepare(topics: ["t"], subscription: "s", flow_initial: 10, flow_threshold: 10)
      end
    end
  end

  describe ":consumer_ready" do
    test "registers the worker with the window it granted itself" do
      assert {:noreply, [], new_state} =
               Producer.handle_info({:consumer_ready, self(), @context}, %{state() | consumers: %{}})

      pid = self()
      assert %{^pid => {@context, 10}} = new_state.consumers
    end

    test "forgets a worker that goes down, so no refill is sent to it" do
      assert {:noreply, [], new_state} =
               Producer.handle_info({:DOWN, make_ref(), :process, self(), :killed}, state())

      assert new_state.consumers == %{}
    end

    test "removes a restarted worker without removing its same-topic replacement" do
      wait = fn ->
        receive do
          :stop -> :ok
        end
      end

      old_worker = spawn(wait)
      replacement = spawn(wait)

      on_exit(fn ->
        send(old_worker, :stop)
        send(replacement, :stop)
      end)

      assert {:noreply, [], state} =
               Producer.handle_info({:consumer_ready, old_worker, @context}, %{state() | consumers: %{}})

      assert {:noreply, [], state} =
               Producer.handle_info({:consumer_ready, replacement, @context}, state)

      Process.exit(old_worker, :kill)
      assert_receive {:DOWN, ref, :process, ^old_worker, :killed}

      assert {:noreply, [], state} =
               Producer.handle_info({:DOWN, ref, :process, old_worker, :killed}, state)

      assert state.consumers == %{replacement => {@context, 10}}
    end

    test "drops the dead worker's buffered entries and leaves the rest" do
      {:ok, alive} = start_supervised({StubConsumer, self()})
      dead = self()

      buffer =
        :queue.from_list([
          {:message, @message, dead},
          {:message, @message, alive},
          {:permits, dead, 2}
        ])

      state = %{state() | buffer: buffer, demand: 0, consumers: %{dead => {@context, 10}, alive => {@context, 10}}}

      assert {:noreply, [], new_state} =
               Producer.handle_info({:DOWN, make_ref(), :process, dead, :killed}, state)

      assert :queue.to_list(new_state.buffer) == [{:message, @message, alive}]
      refute Map.has_key?(new_state.consumers, dead)
    end
  end

  describe "dispatch" do
    test "wraps a message and leaves it for the acknowledger" do
      assert {:noreply, [%Message{data: "ok", metadata: metadata}], new_state} =
               Producer.handle_info({:pulsar_message, @message, self()}, state())

      assert metadata.message_id_string == "1:2:-1"
      assert metadata.topic == "topic"
      assert :queue.is_empty(new_state.buffer)
      # Nothing is charged until the flow policy reports what the delivery cost.
      pid = self()
      assert %{^pid => {@context, 10}} = new_state.consumers
    end

    test "dispatches up to demand and buffers the rest" do
      buffer =
        1..3
        |> Enum.map(fn _ -> {:message, @message, self()} end)
        |> :queue.from_list()

      state = %{state() | buffer: buffer, demand: 0}

      assert {:noreply, dispatched, new_state} = Producer.handle_demand(2, state)

      assert length(dispatched) == 2
      assert :queue.len(new_state.buffer) == 1
      assert new_state.demand == 0
    end
  end

  describe ":permits_consumed" do
    test "charges the window only once Broadway has taken the delivery's messages" do
      # One delivery: two messages, then the marker saying what the broker charged for it.
      buffer =
        :queue.from_list([
          {:message, @message, self()},
          {:message, @message, self()},
          {:permits, self(), 2}
        ])

      pid = self()

      assert {:noreply, [_first], held} = Producer.handle_demand(1, %{state() | buffer: buffer, demand: 0})
      assert %{^pid => {@context, 10}} = held.consumers
      assert [{:message, _, _}, {:permits, _, 2}] = :queue.to_list(held.buffer)

      assert {:noreply, [_second], charged} = Producer.handle_demand(1, held)
      assert %{^pid => {@context, 8}} = charged.consumers
      assert :queue.is_empty(charged.buffer)
    end

    test "charges a delivery no callback saw without waiting for demand" do
      state = %{state() | demand: 0}

      assert {:noreply, [], new_state} = Producer.handle_info({:permits_consumed, self(), 2}, state)

      pid = self()
      assert %{^pid => {@context, 8}} = new_state.consumers
      assert :queue.is_empty(new_state.buffer)
    end

    test "refills once the window falls to the threshold" do
      {:ok, consumer} = start_supervised({StubConsumer, self()})
      state = %{state() | consumers: %{consumer => {@context, 3}}, flow_threshold: 2, flow_refill: 5}

      assert {:noreply, [], new_state} = Producer.handle_info({:permits_consumed, consumer, 1}, state)

      assert_receive {:send_flow, 5}
      assert %{^consumer => {@context, 7}} = new_state.consumers
    end

    test "refills what a batch overdrew on top of the refill" do
      {:ok, consumer} = start_supervised({StubConsumer, self()})
      state = %{state() | consumers: %{consumer => {@context, 3}}, flow_threshold: 2, flow_refill: 5}

      assert {:noreply, [], new_state} = Producer.handle_info({:permits_consumed, consumer, 10}, state)

      assert_receive {:send_flow, 12}
      assert %{^consumer => {@context, 5}} = new_state.consumers
    end

    test "leaves a consumer that was not charged alone, however low its window" do
      {:ok, charged} = start_supervised({StubConsumer, self()}, id: :charged)
      {:ok, idle} = start_supervised({StubConsumer, self()}, id: :idle)

      state = %{
        state()
        | consumers: %{charged => {@context, 3}, idle => {@context, 0}},
          flow_threshold: 2,
          flow_refill: 5
      }

      assert {:noreply, [], new_state} = Producer.handle_info({:permits_consumed, charged, 1}, state)

      assert_receive {:send_flow, 5}
      refute_receive {:send_flow, _}
      assert %{^idle => {@context, 0}} = new_state.consumers
    end
  end

  describe "consumer ownership" do
    test "stops when a consumer root exits, even normally" do
      root = self()
      state = %{state() | consumer_roots: %{root => "topic"}}

      assert {:stop, {:shutdown, {:consumer_gone, "topic"}}, ^state} =
               Producer.handle_info({:EXIT, root, :normal}, state)
    end
  end

  describe "prepare_for_draining/1" do
    test "marks the stage as draining without emitting anything" do
      assert {:noreply, [], new_state} = Producer.prepare_for_draining(state())

      assert new_state.draining
    end

    test "no more permits are granted once draining" do
      {:ok, consumer} = start_supervised({StubConsumer, self()})

      state = %{
        state()
        | consumers: %{consumer => {@context, 3}},
          flow_threshold: 2,
          flow_refill: 5,
          draining: true
      }

      assert {:noreply, [], new_state} = Producer.handle_info({:permits_consumed, consumer, 1}, state)

      refute_receive {:send_flow, _permits}
      assert %{^consumer => {@context, 2}} = new_state.consumers
    end
  end

  describe "unexpected messages" do
    test "are ignored rather than taking the stage and its consumer roots down" do
      assert {:noreply, [], new_state} = Producer.handle_info(:unexpected, state())

      assert new_state == state()
    end

    test "do not consume demand or disturb the buffer" do
      buffered = %{state() | buffer: :queue.from_list([{:permits, self(), 1}]), demand: 7}

      assert {:noreply, [], new_state} = Producer.handle_info({:some, :tuple}, buffered)

      assert new_state.demand == 7
      assert :queue.to_list(new_state.buffer) == [{:permits, self(), 1}]
    end
  end

  defp state do
    %{
      consumers: %{self() => {@context, 10}},
      consumer_roots: %{},
      demand: 10,
      buffer: :queue.new(),
      flow_initial: 10,
      flow_threshold: 2,
      flow_refill: 5,
      draining: false
    }
  end
end

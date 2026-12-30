defmodule OffBroadway.Pulsar.ConsumerTest do
  use ExUnit.Case, async: true

  alias OffBroadway.Pulsar.Consumer
  alias OffBroadwayPulsar.Test.Support.Utils

  describe "handle_message/2" do
    test "forwards a complete message and leaves it unacknowledged" do
      state = active_state_callback_state()
      message = %Pulsar.Message{payload: "ok"}

      assert Consumer.handle_message(message, state) == {:noreply, state}

      assert_receive {:pulsar_message, ^message, consumer_pid, %{topic: "my-topic"}}
      assert consumer_pid == self()
    end
  end

  describe "report_permits/2" do
    test "reports what a delivery cost, keyed by the worker" do
      assert Consumer.report_permits(%{consumed: 3, outstanding: 7}, self()) == :ok

      assert_receive {:permits_consumed, consumer_pid, 3}
      assert consumer_pid == self()
    end

    test "stays quiet when a delivery cost nothing" do
      assert Consumer.report_permits(%{consumed: 0, outstanding: 10}, self()) == :ok

      refute_receive {:permits_consumed, _, _}
    end
  end

  describe "Failover active state" do
    test "invokes the MFA callback for active transitions" do
      state = active_state_callback_state()

      assert Consumer.became_active(state) == {:noreply, state}

      assert_receive {:active_state_callback,
                      %{
                        active_state: :active,
                        topic: "my-topic",
                        subscription: "my-subscription",
                        consumer_pid: consumer_pid
                      }, :configured_argument}

      assert consumer_pid == self()
    end

    test "invokes the MFA callback for passive transitions" do
      state = active_state_callback_state()

      assert Consumer.became_passive(state) == {:noreply, state}

      assert_receive {:active_state_callback,
                      %{
                        active_state: :passive,
                        topic: "my-topic",
                        subscription: "my-subscription",
                        consumer_pid: consumer_pid
                      }, :configured_argument}

      assert consumer_pid == self()
    end

    test "handles transitions when no callback is configured" do
      state = %{active_state_callback_state() | active_state_callback: nil}

      assert Consumer.became_active(state) == {:noreply, state}
      assert Consumer.became_passive(state) == {:noreply, state}
      refute_receive {:active_state_callback, _, _}
    end

    test "propagates callback exceptions" do
      state = %{
        active_state_callback_state()
        | active_state_callback: {__MODULE__, :raise_from_active_state, []}
      }

      assert_raise RuntimeError, "intentional callback failure", fn ->
        Consumer.became_active(state)
      end
    end
  end

  def raise_from_active_state(_metadata), do: raise("intentional callback failure")

  defp active_state_callback_state do
    %{
      broadway_producer: self(),
      context: %{
        topic: "my-topic",
        base_topic: "my-topic",
        partition: nil,
        subscription_name: "my-subscription",
        subscription_type: :failover,
        consumer_name: "my-topic-my-subscription-0"
      },
      active_state_callback: {Utils, :notify_active_state, [self(), :configured_argument]}
    }
  end
end

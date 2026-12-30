defmodule OffBroadwayPulsar.Test.Support.System do
  @moduledoc """
  Helper functions for managing the test environment (i.e. Pulsar).
  """

  @admin_url "http://localhost:8080/admin/v2"

  def start_pulsar do
    {_output, 0} = System.cmd("docker", ["compose", "up", "-d", "--wait"], stderr_to_stdout: true)
    :ok
  end

  def stop_pulsar do
    {_output, 0} = System.cmd("docker", ["compose", "down", "-v"], stderr_to_stdout: true)
    :ok
  end

  def service_url, do: "pulsar://localhost:6650"

  @doc """
  The full name of a topic in the namespace of this test run.
  """
  def topic(name), do: "persistent://#{ExUnit.configuration()[:pulsar_namespace]}/#{name}"

  def create_namespace(namespace), do: admin("PUT", "namespaces/#{namespace}")

  def delete_namespace(namespace), do: admin("DELETE", "namespaces/#{namespace}?force=true")

  def create_topic(topic), do: admin("PUT", path(topic))

  def create_partitioned_topic(topic, partitions), do: admin("PUT", "#{path(topic)}/partitions", "#{partitions}")

  @doc """
  Updates the partition count of an existing partitioned topic.
  The new count must be greater than the current count.
  """
  def update_partitions(topic, partitions), do: admin("POST", "#{path(topic)}/partitions", "#{partitions}")

  @doc """
  The one consumer of `subscription` on `topic`, as the broker's topic stats report it.
  """
  def consumer_stats(topic, subscription) do
    stats = "GET" |> request("#{path(topic)}/stats") |> JSON.decode!()
    %{"subscriptions" => %{^subscription => %{"consumers" => [consumer]}}} = stats
    consumer
  end

  defp path("persistent://" <> name), do: "persistent/#{name}"

  defp admin(method, path, body \\ "") do
    request(method, path, body)
    :ok
  end

  # Follows redirects, since a broker sends requests about a topic to the one that serves it.
  defp request(method, path, body \\ "") do
    args = ["-sS", "--fail-with-body", "-L", "-X", method, "-H", "Content-Type: application/json", "-d", body]

    case System.cmd("curl", args ++ ["#{@admin_url}/#{path}"], stderr_to_stdout: true) do
      {output, 0} -> output
      {output, _status} -> raise "#{method} #{path} failed: #{output}"
    end
  end
end

alias OffBroadwayPulsar.Test.Support.System, as: Fixture

Logger.configure(level: :info)

Application.put_env(:junit_formatter, :report_dir, "test/reports")
Application.put_env(:junit_formatter, :report_file, "junit.xml")
Application.put_env(:junit_formatter, :automatic_create_dir?, true)

namespace = "public/off-broadway-#{Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)}"

ExUnit.start(formatters: [JUnitFormatter, ExUnit.CLIFormatter], pulsar_namespace: namespace)

# `mix test --exclude integration` needs no broker.
if :integration not in ExUnit.configuration()[:exclude] do
  cleanup =
    case System.get_env("PULSAR_TEST_CLUSTER", "managed") do
      "managed" ->
        Fixture.start_pulsar()
        &Fixture.stop_pulsar/0

      "external" ->
        fn -> Fixture.delete_namespace(namespace) end
    end

  Fixture.create_namespace(namespace)
  ExUnit.after_suite(fn _result -> cleanup.() end)
end

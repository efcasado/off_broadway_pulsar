alias OffBroadwayPulsar.Test.Support.System

Logger.configure(level: :info)

Application.put_env(:junit_formatter, :report_dir, "test/reports")
Application.put_env(:junit_formatter, :report_file, "junit.xml")
Application.put_env(:junit_formatter, :automatic_create_dir?, true)

ExUnit.start(formatters: [JUnitFormatter, ExUnit.CLIFormatter])

# `mix test --exclude integration` needs no broker.
if :integration not in ExUnit.configuration()[:exclude] do
  System.start_pulsar()
  ExUnit.after_suite(fn _ -> System.stop_pulsar() end)
end

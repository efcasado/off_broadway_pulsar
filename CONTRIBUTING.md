# Contributing to off_broadway_pulsar

Bug fixes, features, tests and documentation improvements are welcome. Read the
[architecture guide](docs/architecture.md) before changing how the producer starts, stops or feeds
its consumers.

This project follows the conventions of
[pulsar-elixir](https://github.com/efcasado/pulsar-elixir/blob/main/CONTRIBUTING.md). This page
covers what is specific to this one.

## Setup

Install [mise](https://mise.jdx.dev/) and Docker, then run:

```sh
mise install
mix deps.get
```

## Checks

CI runs the formatter, the compiler, Credo, Dialyzer and the tests:

```sh
mix format --check-formatted
MIX_ENV=test mix compile --warnings-as-errors
MIX_ENV=test mix credo --strict
MIX_ENV=test mix dialyzer
mix test
```

`mix test --exclude integration` runs the unit tests alone and needs no broker.

The integration tests start Pulsar with Docker Compose and stop it when they finish. If Pulsar is
already running, from `make up` or from the pulsar-elixir test cluster, use that one instead:

```sh
PULSAR_TEST_CLUSTER=external mix test
```

Each run creates its own namespace and, on a cluster it did not start, deletes it at the end. Any
other broker needs `forceDeleteNamespaceAllowed=true` for that.

## Testing against a local pulsar-elixir

Replace the `:pulsar` dependency in `mix.exs` with the path to your checkout, then run
`mix deps.get` and the tests. Do not commit the change.

```elixir
{:pulsar, path: "../pulsar-elixir"}
```

## Pull requests

Keep each pull request focused on one change, with the tests and documentation it needs.

Pull requests are squash-merged, and the title becomes the commit message. Write it as a
[Conventional Commit](https://www.conventionalcommits.org/en/v1.0.0/), such as
`fix: flush acknowledgements when the pipeline shuts down`, with a `!` before the colon for a
breaking change. Release Please uses it to set the version and write `CHANGELOG.md`, so don't edit
either by hand.

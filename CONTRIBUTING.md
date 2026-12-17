# Contributing

## Before Editing

1. Read [`AGENTS.md`](AGENTS.md) and the affected module's documentation.
2. Run the narrow baseline tests for the module.
3. Identify owned dependencies and reverse dependants of the affected package.
4. Preserve unrelated work and generated or corpus provenance.

Before changing message mapping, publication outcomes, settlement, queue
policy, topology, or another protocol-facing behavior, review the
[specification decision register](docs/specification-decisions.md). Update the
register, conformance manifests, decision history, compatibility notes, and
changelog together when a decision changes. Superseded decisions remain in
the register and ledger with a replacement link.

## Changes

Keep commits focused and conventional. Update every affected changelog with
the behavior and migration impact. Public API changes require compatibility
evidence and documentation. Specification behavior requires a decision record,
fixture coverage, and interoperability evidence.

New direct dependencies and dependency updates must follow the
[dependency governance policy](AGENTS.md#dependencies-and-supply-chain).
Package-local update bots are forbidden; repository policy owns every module
and action update.

Mutation testing is optional and developer-local, not a PR prerequisite.

Do not fork shared verification workflows, add permanent replacements, machine-specific
paths, bypass flags, broad mutation exclusions, or aggregate quality metrics
that hide a failing package.

## Verification

Use Go 1.27.2; the public module minimum remains Go 1.27.0. An isolated
checkout needs no sibling repositories or coordination goal files. Begin
with deterministic tests and one active target when publication validation
changes, using a disposable cache per bounded session:

```bash
(
  set -eu
  GOCACHE="$(mktemp -d)"
  export GOCACHE
  trap 'rm -rf "${GOCACHE}"' EXIT
  GOWORK=off go test ./...
  GOWORK=off go test . -run '^$' -fuzz '^FuzzPublicationValidation$' -fuzztime=2s -timeout=2m
)
```

Deterministic tests execute fuzz seeds/corpus, not active fuzzing, and do not
qualify live brokers. Fake channels do not prove TLS, live AMQP behavior or
PHP interoperability. The module has no default service or tag.

`scripts/check.sh` runs the same checks as CI: `go vet`, `go test -race`, the
glippy lint configured in `.glippy.toml`, govulncheck and gosec. Tool versions
are pinned in `tools/go.mod`, so the Go toolchain is the only prerequisite.
Run one step with `scripts/check.sh test` (or `vet`, `lint`, `vuln`, `gosec`).
`API_BASE=<commit> scripts/check.sh api` fails on incompatible API changes
since that commit; CI runs it against the pull request's base.
CI also validates the operator fixtures
(`scripts/validate-operator-fixtures.sh`) and runs a 10,000-iteration fuzz
smoke for each fuzz target.

glippy accepts the existing findings recorded in `.glippy-baseline.json`; new
findings fail. Fix a finding, or suppress it inline with
`//glippy:ignore <rule> <reason>`. Regenerate the baseline after fixing
findings with:

```bash
GOWORK=off go tool -modfile=tools/go.mod glippy lint --config=.glippy.toml --generate-baseline=.glippy-baseline.json ./...
```

Secret scanning runs gitleaks with `.gitleaks.toml`. Reviewed false positives
go in `.gitleaksignore` as exact finding fingerprints.

PR/push changes outside the explicitly named non-executable policy documents
jointly select the existing single-node TLS and PHP interoperability jobs
(two jobs, each capped at twenty minutes). Executable verifier/configuration,
workflow, source, tests, protocol fixtures and unknown paths remain selected;
missing or invalid Git evidence fails the selector. Policy-only changes keep
mandatory local/workflow/security checks without live fixtures. The selector
has a two-minute bound. Required demands success for selected jobs and exactly
skipped for unselected jobs; missing, failed or cancelled results never pass.

Workflow dispatch with `full_assurance: true` also selects all unchanged
broker/PHP/performance/cluster campaigns: 19 matrix executions, each capped at
twenty minutes. Scheduled CI is bounded and does not automatically run those
campaigns. Broker- and PHP-backed suites remain CI-owned as documented in
[live broker testing](docs/live-broker-testing.md); operator checking validates
fixtures, not a live Kubernetes deployment. Report unavailable or failing
commands; bounded checks alone do not establish release qualification.

## Adding A Module

Follow the [repository structure policy](AGENTS.md#repository-structure). New
modules require an explicit purpose, ownership boundary, dependency review,
full quality gates, documentation, changelog, license, security policy and
compatibility plan.

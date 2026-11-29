# Spectre Ledger public API — 0.1.2

[Current README](../README.md) · [AgentServer integration](SPECTRE_0_4.md) · [Migration](MIGRATING_TO_0_4.md)

This file is the normative public API manifest for Spectre Ledger `0.1.2`,
which targets Spectre `~> 0.4.2 or ~> 0.5.0`. Compatibility guarantees apply only to the
modules and callables listed below. Anything absent from this manifest is an
implementation detail, even when exported by the BEAM.

Default arguments are expanded into every callable arity. For listed modules,
documented types and documented struct fields are also public. A module with no
callable row exposes only its documented module, type, or struct contract.

`test/public_api_manifest_test.exs` parses this manifest after a clean compile
and verifies every declared module, function, macro, and callback against the
application's compiled BEAM surface.

## AgentServer coordination contract

`ServerStore` is a distinct compacting Store, not the append-only Instance archive.
Revisions are opaque; new/recreated keys use a global watermark. The generated
`ledger/3` helper exposes only current-checkpoint metadata and is not a facade export.
See [lifecycle and formats](SPECTRE_0_4.md).

## Manifest

- `Spectre.Ledger.ServerStore`
  - functions: `start_link/1`, `fetch/2`, `put_new/3`, `compare_and_swap/4`, `delete/3`, `list/2`, `list/3`, `entries/2`, `entries/3`, `compact/1`, `gam_ledger/1`, `gam_domain/1`

- `Spectre.Ledger.ServerStore.Postgres`
  - functions: `start_link/1`, `fetch/2`, `put_new/3`, `compare_and_swap/4`, `delete/3`, `list/2`, `list/3`, `migration_sql/0`, `migration_sql/1`, `drop_sql/0`, `drop_sql/1`, `gam_ledger/1`, `gam_domain/1`
- `Spectre.Ledger.DomainStore`
  - functions: `migration_sql/0`, `migration_sql/1`, `upgrade_sql/0`, `upgrade_sql/1`

- `Mix.Tasks.SpectreLedger.Doctor`
- `Mix.Tasks.SpectreLedger.Gen.Migration`
- `Spectre.Ledger`
  - functions: `server_checkpoint_store/2`, `version/0`
- `Spectre.Ledger.Doctor`
  - functions: `run/0`, `run/1`, `contract_version/0`
- `Spectre.Ledger.Doctor.Report`
  - functions: `to_map/1`, `format/1`, `format/2`, `acceptable?/1`, `acceptable?/2`
- `Spectre.Ledger.Telemetry`
  - functions: `emit/1`, `emit/2`, `emit/3`, `emit/4`, `id_digest/1`, `reason_class/1`
## Domain projection storage

`Spectre.Ledger.DomainStore` implements `Spectre.GAM.Projection`
through `open/2`, `head/2`, `commit/5`, `fetch/4`, `page/4` and `select/5`;
`migration_sql/0,1` supplies the application-owned DDL; `upgrade_sql/0,1`
adds indexed selection columns to an existing derived projection table. Domain records and
revision-fenced pages are administrative reads. The optional coordination
callback `gam_domain/1` binds both history and projection on the host Repo.
With this adapter the Domain retains its foundation and active work, loading
historical dependencies for each command. Full views can still materialize
history temporarily; paginated administrative reads avoid that cost.

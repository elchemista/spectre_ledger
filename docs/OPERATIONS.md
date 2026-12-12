# Storage operations

Configure the application-owned Repo and apply the coordination, canonical history and projection migrations from the [AgentServer storage guide](SPECTRE_0_4.md).

Run `mix spectre_ledger.doctor` to check the installed packages. With a running Repo, `Spectre.Ledger.Doctor.run(backend: :postgres, repo: MyApp.Repo)` also checks whether the five storage tables exist. Supply `:schema`, `:table` or `:table_prefix` for a custom installation. The probe runs a read-only catalog query.

Use `Spectre.GAM.History.verify/2` to check a journal. A verified history can rebuild its derived projection. Preserve both canonical history and AgentServer checkpoints in backups.

## Compress new PostgreSQL history batches

```elixir
server_store: [backend: :postgres, repo: MyApp.Repo, gam_compressed: true]
```

The default is false. ExGAM stores the compressed canonical bytes when
they take less space, preserving batch IDs, revision numbers and digests.
Existing rows stay in place. Both modes can read a journal containing
plain and compressed batches. There is no schema change. PostgreSQL keeps
the coordination and projection rows in their original format.

Run `MIX_ENV=test PROFILE_GAM_COMPRESSED=1 mix run bench/otp_profile.exs`
and repeat with `PROFILE_GAM_COMPRESSED=0` and a separate `PROFILE_OUTPUT`
directory. Compare the canonical payload bytes in the reports. Index
sizes and physical database allocation require separate measurements.

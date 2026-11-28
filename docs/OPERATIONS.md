# Storage operations

Configure the application-owned Repo and apply the coordination, canonical history and projection migrations from the [AgentServer storage guide](SPECTRE_0_4.md).

Run `mix spectre_ledger.doctor` to check the installed packages. With a running Repo, `Spectre.Ledger.Doctor.run(backend: :postgres, repo: MyApp.Repo)` also checks whether the five storage tables exist. Supply `:schema`, `:table` or `:table_prefix` for a custom installation. The probe runs a read-only catalog query.

Use `Spectre.GAM.History.verify/2` to check a journal. A verified history can rebuild its derived projection. Preserve both canonical history and AgentServer checkpoints in backups.

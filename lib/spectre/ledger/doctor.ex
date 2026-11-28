defmodule Spectre.Ledger.Doctor do
  @moduledoc "Checks the Spectre core and installed Ledger storage contract."
  alias Spectre.Doctor, as: CoreDoctor
  alias Spectre.Ledger.Doctor.Report
  alias Spectre.Stack.Installable
  @contract_version 1
  @options [:core, :backend, :repo, :schema, :table, :table_prefix]
  @sql :"Elixir.Ecto.Adapters.SQL"

  def run(opts \\ []) do
    with :ok <- validate(opts),
         {:ok, core} <- CoreDoctor.run(Keyword.get(opts, :core, [])) do
      checks = [
        safe("ledger.package", &package_check/0),
        safe("ledger.storage", fn -> storage(opts) end)
      ]

      {:ok, report(core, checks)}
    end
  end

  defp validate(opts) do
    if Keyword.keyword?(opts) and Keyword.keys(opts) -- @options == [] and
         Enum.uniq(Keyword.keys(opts)) == Keyword.keys(opts) and
         Keyword.keyword?(Keyword.get(opts, :core, [])) and
         Keyword.get(opts, :backend) in [nil, :postgres] and
         (opts[:backend] == :postgres or Keyword.keys(opts) -- [:core] == []) do
      :ok
    else
      {:error, :invalid_ledger_doctor_options}
    end
  end

  defp storage(opts) do
    if opts[:backend] == :postgres do
      postgres_check(opts)
    else
      check(:skipped, "ledger.storage", :storage_not_requested)
    end
  end

  defp postgres_check(opts) do
    repo = opts[:repo]
    table = Keyword.get(opts, :table, "spectre_server_store")

    with {:ok, _ddl} <-
           Spectre.Ledger.ServerStore.Postgres.migration_sql(
             Keyword.take(opts, [:schema, :table])
           ),
         {:ok, %{schema: schema, table_prefix: prefix}} <-
           Spectre.GAM.History.namespace(Keyword.take(opts, [:schema, :table_prefix])),
         true <-
           is_atom(repo) and not is_nil(repo) and Code.ensure_loaded?(repo) and
             Code.ensure_loaded?(@sql) do
      tables = [
        table
        | Enum.map(
            ["heads", "batches", "projection_heads", "projection_rows"],
            &(prefix <> "_" <> &1)
          )
      ]

      names = Enum.map(tables, &(schema <> "." <> &1))
      sql = "SELECT count(to_regclass(t)) FROM unnest($1::text[]) AS names(t)"

      case apply(@sql, :query, [repo, sql, [names], [timeout: 4_000, log: false]]) do
        {:ok, %{rows: [[count]]}} when count == length(tables) ->
          check(:ok, "ledger.storage", :storage_tables_present, %{table_count: count})

        {:ok, %{rows: [[count]]}} ->
          check(:error, "ledger.storage", :storage_tables_missing, %{table_count: count})

        _ ->
          check(:error, "ledger.storage", :storage_unavailable)
      end
    else
      _ -> check(:error, "ledger.storage", :invalid_postgres_configuration)
    end
  end

  def contract_version, do: @contract_version

  defp package_check do
    case Installable.verify(Spectre.Ledger) do
      {:ok, package} ->
        check(:ok, "ledger.package", :ledger_package_valid, %{
          version: package.version,
          contract: package.contract
        })

      _error ->
        check(:error, "ledger.package", :ledger_package_invalid)
    end
  end

  defp safe(id, callback) do
    case callback.() do
      %{id: ^id, status: status, code: code, summary: summary, details: details} = result
      when status in [:ok, :warning, :error, :skipped] and is_atom(code) and
             is_binary(summary) and is_map(details) ->
        result

      _invalid ->
        check(:error, id, :ledger_doctor_check_invalid)
    end
  rescue
    _exception -> check(:error, id, :ledger_doctor_check_exception)
  catch
    _kind, _reason -> check(:error, id, :ledger_doctor_check_failure)
  end

  defp check(status, id, code, details \\ %{}) do
    summary = code |> code_name() |> String.replace("_", " ")
    %{id: id, status: status, code: code, summary: summary, details: details}
  end

  defp code_name(code) when is_atom(code), do: Atom.to_string(code)

  defp report(core, checks) do
    ledger_counts = Enum.frequencies_by(checks, & &1.status)

    summary = %{
      total: core.summary.total + length(checks),
      passed: core.summary.passed + (ledger_counts[:ok] || 0),
      warnings: core.summary.warnings + (ledger_counts[:warning] || 0),
      errors: core.summary.errors + (ledger_counts[:error] || 0),
      skipped: core.summary.skipped + (ledger_counts[:skipped] || 0)
    }

    status =
      cond do
        summary.errors > 0 -> :error
        summary.warnings > 0 -> :warning
        true -> :ok
      end

    %Report{
      contract_version: @contract_version,
      ledger_version: Spectre.Ledger.version(),
      status: status,
      core: core,
      checks: checks,
      summary: summary
    }
  end
end

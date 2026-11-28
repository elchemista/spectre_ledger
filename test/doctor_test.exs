defmodule SpectreLedger.DoctorTest do
  use ExUnit.Case, async: false

  alias Spectre.Ledger.Doctor
  alias Spectre.Ledger.Doctor.Report

  test "checks package and core with an optional read-only storage probe" do
    assert {:ok, report} = Doctor.run()
    assert report.summary.total == report.core.summary.total + 2
    assert Enum.any?(report.checks, &(&1.code == :ledger_package_valid))
    assert Enum.any?(report.checks, &(&1.code == :storage_not_requested))
    assert Doctor.contract_version() == 1
    assert {:ok, unavailable} = Doctor.run(backend: :postgres)
    assert unavailable.status == :error
    assert Enum.any?(unavailable.checks, &(&1.code == :invalid_postgres_configuration))
  end

  test "rejects unknown, duplicate and malformed options" do
    for opts <- [:invalid, [core: :invalid], [secret: "private"], [core: [], core: []]] do
      assert {:error, :invalid_ledger_doctor_options} = Doctor.run(opts)
    end
  end

  test "text output includes the core checks that contribute to its summary" do
    assert {:ok, report} = Doctor.run(core: [packages: []])
    assert report.status == :error
    assert report.summary.errors > 0

    text = Report.format(report, :text)
    assert text =~ "packages.compatibility"
    assert text =~ "packages_empty"
  end

  test "mix task emits JSON, accepts warnings normally, and strict mode fails" do
    Mix.shell(Mix.Shell.Process)

    Mix.Task.reenable("spectre_ledger.doctor")
    assert :ok = Mix.Tasks.SpectreLedger.Doctor.run(["--format", "json"])
    assert_received {:mix_shell, :info, [json]}
    assert %{"status" => "ok"} = Jason.decode!(IO.iodata_to_binary(json))

    Mix.Task.reenable("spectre_ledger.doctor")

    assert :ok = Mix.Tasks.SpectreLedger.Doctor.run(["--strict"])

    Mix.Task.reenable("spectre_ledger.doctor")

    assert_raise Mix.Error, ~r/\[spectre_ledger_doctor_invalid_backend\]/, fn ->
      Mix.Tasks.SpectreLedger.Doctor.run(["--backend", "unknown"])
    end

    Mix.Task.reenable("spectre_ledger.doctor")

    assert_raise Mix.Error, ~r/\[spectre_ledger_doctor_invalid_format\]/, fn ->
      Mix.Tasks.SpectreLedger.Doctor.run(["--format", "yaml"])
    end

    Mix.Task.reenable("spectre_ledger.doctor")

    assert_raise Mix.Error, ~r/\[spectre_ledger_doctor_invalid_repo\]/, fn ->
      Mix.Tasks.SpectreLedger.Doctor.run(["--repo", "not-a-module"])
    end

    Mix.Task.reenable("spectre_ledger.doctor")

    assert_raise Mix.Error, ~r/\[spectre_ledger_doctor_invalid_arguments\]/, fn ->
      Mix.Tasks.SpectreLedger.Doctor.run(["unexpected"])
    end
  end

  test "Report redacts unsupported detail values and normalizes keys" do
    assert {:ok, report} = Doctor.run()

    check = %{
      id: "redaction",
      status: :ok,
      code: :redaction_checked,
      summary: "redaction checked",
      details: %{
        :atom_key => [:ok, self()],
        "string_key" => :value,
        self() => self()
      }
    }

    custom = %{report | checks: [check]}
    data = custom |> Report.format() |> then(fn _text -> Report.to_map(custom) end)

    assert %{
             "atom_key" => ["ok", "<redacted>"],
             "string_key" => "value",
             "redacted_key" => "<redacted>"
           } = hd(data.checks).details
  end
end

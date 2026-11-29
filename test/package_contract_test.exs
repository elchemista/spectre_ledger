defmodule SpectreLedger.PackageContractTest do
  use ExUnit.Case, async: true
  alias Spectre.Stack.Conformance, as: StackConformance
  alias Spectre.Stack.Installable

  test "package manifest declares compatibility with Spectre" do
    assert {:ok, package} = Installable.verify(Spectre.Ledger)
    assert package.id == :spectre_ledger
    assert package.version == "0.1.2"
    assert package.spectre == "~> 0.4.2 or ~> 0.5.0"
    assert package.agent_extensions == []
    assert package.operations == []
    assert package.actions == []
    assert package.resources == [{:spectre_ledger, :server_store}]

    assert {:ok, report} = StackConformance.run([Spectre.Ledger])
    assert report.core_version == Spectre.version()
    assert report.package_count == 1
  end
end

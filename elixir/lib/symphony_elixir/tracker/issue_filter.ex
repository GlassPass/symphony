defmodule SymphonyElixir.Tracker.IssueFilter do
  @moduledoc false

  alias SymphonyElixir.Config
  alias SymphonyElixir.Linear.Issue

  @spec filter_by_config([term()]) :: [term()]
  def filter_by_config(issues) when is_list(issues) do
    issues
    |> filter_by_identifiers(Config.settings!().tracker.include_issue_identifiers)
  end

  @spec filter_by_identifiers([term()], [String.t()] | nil) :: [term()]
  def filter_by_identifiers(issues, identifiers) when is_list(issues) and is_list(identifiers) do
    identifier_scope = identifier_scope(identifiers)

    if MapSet.size(identifier_scope) == 0 do
      issues
    else
      Enum.filter(issues, &included_issue?(&1, identifier_scope))
    end
  end

  def filter_by_identifiers(issues, _identifiers) when is_list(issues), do: issues

  @spec constrained?([String.t()] | nil) :: boolean()
  def constrained?(identifiers) when is_list(identifiers), do: MapSet.size(identifier_scope(identifiers)) > 0
  def constrained?(_identifiers), do: false

  defp included_issue?(%Issue{identifier: identifier}, identifier_scope) do
    identifier
    |> normalize_identifier()
    |> case do
      nil -> false
      normalized -> MapSet.member?(identifier_scope, normalized)
    end
  end

  defp included_issue?(_issue, _identifier_scope), do: false

  defp identifier_scope(identifiers) when is_list(identifiers) do
    identifiers
    |> Enum.map(&normalize_identifier/1)
    |> Enum.reject(&is_nil/1)
    |> MapSet.new()
  end

  defp normalize_identifier(identifier) when is_binary(identifier) do
    identifier
    |> String.trim()
    |> String.upcase()
    |> case do
      "" -> nil
      normalized -> normalized
    end
  end

  defp normalize_identifier(_identifier), do: nil
end

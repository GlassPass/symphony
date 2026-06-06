defmodule SymphonyElixirWeb.Presenter do
  @moduledoc """
  Shared projections for the observability API and dashboard.
  """

  alias SymphonyElixir.{Config, Orchestrator, StatusDashboard}

  @phase_by_state %{
    "planning" => "planning",
    "ready for work" => "implementation",
    "todo" => "implementation",
    "in progress" => "implementation",
    "rework" => "rework",
    "human review" => "human_review",
    "in review" => "review",
    "pending deployment" => "deployment"
  }

  @spec state_payload(GenServer.name(), timeout()) :: map()
  def state_payload(orchestrator, snapshot_timeout_ms) do
    generated_at = DateTime.utc_now() |> DateTime.truncate(:second) |> DateTime.to_iso8601()

    case Orchestrator.snapshot(orchestrator, snapshot_timeout_ms) do
      %{} = snapshot ->
        %{
          generated_at: generated_at,
          counts: %{
            running: length(snapshot.running),
            retrying: length(snapshot.retrying)
          },
          running: Enum.map(snapshot.running, &running_entry_payload/1),
          retrying: Enum.map(snapshot.retrying, &retry_entry_payload/1),
          codex_totals: snapshot.codex_totals,
          polling: polling_payload(Map.get(snapshot, :polling)),
          runtime: Map.get(snapshot, :runtime),
          rate_limits: snapshot.rate_limits
        }

      :timeout ->
        %{generated_at: generated_at, error: %{code: "snapshot_timeout", message: "Snapshot timed out"}}

      :unavailable ->
        %{generated_at: generated_at, error: %{code: "snapshot_unavailable", message: "Snapshot unavailable"}}
    end
  end

  @spec issue_payload(String.t(), GenServer.name(), timeout()) :: {:ok, map()} | {:error, :issue_not_found}
  def issue_payload(issue_identifier, orchestrator, snapshot_timeout_ms) when is_binary(issue_identifier) do
    case Orchestrator.snapshot(orchestrator, snapshot_timeout_ms) do
      %{} = snapshot ->
        running = Enum.find(snapshot.running, &(&1.identifier == issue_identifier))
        retry = Enum.find(snapshot.retrying, &(&1.identifier == issue_identifier))

        if is_nil(running) and is_nil(retry) do
          {:error, :issue_not_found}
        else
          {:ok, issue_payload_body(issue_identifier, running, retry)}
        end

      _ ->
        {:error, :issue_not_found}
    end
  end

  @spec refresh_payload(GenServer.name()) :: {:ok, map()} | {:error, :unavailable}
  def refresh_payload(orchestrator) do
    case Orchestrator.request_refresh(orchestrator) do
      :unavailable ->
        {:error, :unavailable}

      payload ->
        {:ok, Map.update!(payload, :requested_at, &DateTime.to_iso8601/1)}
    end
  end

  defp issue_payload_body(issue_identifier, running, retry) do
    entry = first_entry(running, retry)

    %{
      issue_identifier: issue_identifier,
      issue_id: issue_id_from_entries(running, retry),
      status: issue_status(running, retry),
      phase: entry_phase(entry, issue_identifier),
      run_id: entry_run_id(entry, issue_identifier),
      runtime_adapter: entry_value(entry, :runtime_adapter),
      model_id: entry_value(entry, :model_id),
      log_reference: log_reference(entry),
      failure_reason: failure_reason(entry),
      timeout_reason: timeout_reason(entry),
      workspace: %{
        path: workspace_path(issue_identifier, running, retry),
        host: workspace_host(running, retry)
      },
      attempts: %{
        restart_count: restart_count(retry),
        current_retry_attempt: retry_attempt(retry)
      },
      running: running_issue_payload_or_nil(running),
      retry: retry_issue_payload_or_nil(retry),
      logs: %{
        codex_session_logs: log_references([running, retry])
      },
      recent_events: recent_events_for_running(running),
      last_error: last_error(running, retry),
      tracked: %{}
    }
  end

  defp first_entry(nil, retry), do: retry
  defp first_entry(running, _retry), do: running

  defp entry_value(nil, _key), do: nil
  defp entry_value(entry, key) when is_map(entry), do: Map.get(entry, key)

  defp issue_id_from_entries(running, retry),
    do: (running && running.issue_id) || (retry && retry.issue_id)

  defp restart_count(retry), do: max(retry_attempt(retry) - 1, 0)
  defp retry_attempt(nil), do: 0
  defp retry_attempt(retry), do: retry.attempt || 0

  defp running_entry_payload(entry) do
    %{
      issue_id: entry.issue_id,
      issue_identifier: entry.identifier,
      state: entry.state,
      phase: entry_phase(entry, entry.identifier),
      status: running_status(entry),
      runtime_adapter: Map.get(entry, :runtime_adapter),
      model_id: Map.get(entry, :model_id),
      worker_host: Map.get(entry, :worker_host),
      workspace_path: Map.get(entry, :workspace_path),
      session_id: entry.session_id,
      run_id: entry_run_id(entry, entry.identifier),
      turn_count: Map.get(entry, :turn_count, 0),
      last_event: entry.last_codex_event,
      last_message: summarize_message(entry.last_codex_message),
      started_at: iso8601(entry.started_at),
      last_event_at: iso8601(entry.last_codex_timestamp),
      failure_reason: failure_reason(entry),
      timeout_reason: timeout_reason(entry),
      log_path: Map.get(entry, :log_path),
      log_reference: log_reference(entry),
      exit_code: Map.get(entry, :exit_code),
      duration_ms: Map.get(entry, :duration_ms),
      droid_command: Map.get(entry, :droid_command),
      droid_argv: Map.get(entry, :droid_argv),
      execution_identity: Map.get(entry, :execution_identity),
      branch: Map.get(entry, :branch),
      routing: Map.get(entry, :routing),
      tokens: %{
        input_tokens: entry.codex_input_tokens,
        output_tokens: entry.codex_output_tokens,
        total_tokens: entry.codex_total_tokens
      }
    }
  end

  defp retry_entry_payload(entry) do
    %{
      issue_id: entry.issue_id,
      issue_identifier: entry.identifier,
      attempt: entry.attempt,
      due_at: due_at_iso8601(entry.due_in_ms),
      error: entry.error,
      phase: entry_phase(entry, entry.identifier),
      status: retry_status(entry),
      runtime_adapter: Map.get(entry, :runtime_adapter),
      model_id: Map.get(entry, :model_id),
      session_id: Map.get(entry, :session_id),
      run_id: entry_run_id(entry, entry.identifier),
      worker_host: Map.get(entry, :worker_host),
      workspace_path: Map.get(entry, :workspace_path),
      failure_reason: failure_reason(entry),
      timeout_reason: timeout_reason(entry),
      log_path: Map.get(entry, :log_path),
      log_reference: log_reference(entry),
      exit_code: Map.get(entry, :exit_code),
      duration_ms: Map.get(entry, :duration_ms),
      routing: Map.get(entry, :routing),
      droid_command: Map.get(entry, :droid_command),
      droid_argv: Map.get(entry, :droid_argv),
      execution_identity: Map.get(entry, :execution_identity),
      branch: Map.get(entry, :branch)
    }
  end

  defp running_issue_payload(running) do
    %{
      worker_host: Map.get(running, :worker_host),
      workspace_path: Map.get(running, :workspace_path),
      runtime_adapter: Map.get(running, :runtime_adapter),
      phase: entry_phase(running, running.identifier),
      status: running_status(running),
      model_id: Map.get(running, :model_id),
      session_id: running.session_id,
      run_id: entry_run_id(running, running.identifier),
      turn_count: Map.get(running, :turn_count, 0),
      state: running.state,
      started_at: iso8601(running.started_at),
      last_event: running.last_codex_event,
      last_message: summarize_message(running.last_codex_message),
      last_event_at: iso8601(running.last_codex_timestamp),
      failure_reason: failure_reason(running),
      timeout_reason: timeout_reason(running),
      log_path: Map.get(running, :log_path),
      log_reference: log_reference(running),
      exit_code: Map.get(running, :exit_code),
      duration_ms: Map.get(running, :duration_ms),
      droid_command: Map.get(running, :droid_command),
      droid_argv: Map.get(running, :droid_argv),
      execution_identity: Map.get(running, :execution_identity),
      branch: Map.get(running, :branch),
      routing: Map.get(running, :routing),
      tokens: %{
        input_tokens: running.codex_input_tokens,
        output_tokens: running.codex_output_tokens,
        total_tokens: running.codex_total_tokens
      }
    }
  end

  defp running_issue_payload_or_nil(nil), do: nil
  defp running_issue_payload_or_nil(running), do: running_issue_payload(running)

  defp retry_issue_payload(retry) do
    %{
      attempt: retry.attempt,
      due_at: due_at_iso8601(retry.due_in_ms),
      error: retry.error,
      phase: entry_phase(retry, retry.identifier),
      status: retry_status(retry),
      runtime_adapter: Map.get(retry, :runtime_adapter),
      model_id: Map.get(retry, :model_id),
      session_id: Map.get(retry, :session_id),
      run_id: entry_run_id(retry, retry.identifier),
      worker_host: Map.get(retry, :worker_host),
      workspace_path: Map.get(retry, :workspace_path),
      failure_reason: failure_reason(retry),
      timeout_reason: timeout_reason(retry),
      log_path: Map.get(retry, :log_path),
      log_reference: log_reference(retry),
      exit_code: Map.get(retry, :exit_code),
      duration_ms: Map.get(retry, :duration_ms),
      routing: Map.get(retry, :routing),
      droid_command: Map.get(retry, :droid_command),
      droid_argv: Map.get(retry, :droid_argv),
      execution_identity: Map.get(retry, :execution_identity),
      branch: Map.get(retry, :branch)
    }
  end

  defp retry_issue_payload_or_nil(nil), do: nil
  defp retry_issue_payload_or_nil(retry), do: retry_issue_payload(retry)

  defp workspace_path(issue_identifier, running, retry) do
    (running && Map.get(running, :workspace_path)) ||
      (retry && Map.get(retry, :workspace_path)) ||
      fallback_workspace_path(issue_identifier)
  end

  defp fallback_workspace_path(issue_identifier) when is_binary(issue_identifier) do
    case Config.settings() do
      {:ok, settings} -> Path.join(settings.workspace.root, issue_identifier)
      {:error, _reason} -> nil
    end
  end

  defp fallback_workspace_path(_issue_identifier), do: nil

  defp workspace_host(running, retry) do
    (running && Map.get(running, :worker_host)) || (retry && Map.get(retry, :worker_host))
  end

  defp recent_events_payload(running) do
    [
      %{
        at: iso8601(running.last_codex_timestamp),
        event: running.last_codex_event,
        message: summarize_message(running.last_codex_message)
      }
    ]
    |> Enum.reject(&is_nil(&1.at))
  end

  defp recent_events_for_running(nil), do: []
  defp recent_events_for_running(running), do: recent_events_payload(running)

  defp summarize_message(nil), do: nil
  defp summarize_message(message), do: StatusDashboard.humanize_codex_message(message)

  defp entry_phase(nil, _fallback_identifier), do: "queued"

  defp entry_phase(entry, _fallback_identifier) when is_map(entry) do
    entry
    |> Map.get(:phase)
    |> present_string_or(fn ->
      entry
      |> Map.get(:state)
      |> issue_state_phase()
    end)
  end

  defp issue_state_phase(state) when is_binary(state) do
    normalized =
      state
      |> String.downcase()
      |> String.trim()

    Map.get(@phase_by_state, normalized) || fallback_phase(normalized)
  end

  defp issue_state_phase(_state), do: "runtime"

  defp fallback_phase(""), do: "runtime"
  defp fallback_phase(state), do: state |> String.replace(~r/[^a-z0-9]+/, "_") |> String.trim("_")

  defp running_status(entry) when is_map(entry) do
    Map.get(entry, :status)
    |> present_string_or(fn -> running_status_from_event(Map.get(entry, :last_codex_event), entry) end)
  end

  defp running_status_from_event(event, entry) do
    cond do
      event in [:turn_timed_out, "turn_timed_out"] ->
        "timed_out"

      failure_event?(event) ->
        "failed"

      is_nil(Map.get(entry, :session_id)) and is_nil(event) ->
        "queued"

      true ->
        "running"
    end
  end

  defp retry_status(entry) when is_map(entry) do
    Map.get(entry, :status)
    |> present_string_or(fn ->
      cond do
        present_string?(timeout_reason(entry)) -> "timed_out"
        present_string?(failure_reason(entry)) -> "failed"
        present_string?(Map.get(entry, :error)) -> "failed"
        true -> "queued"
      end
    end)
  end

  defp issue_status(running, _retry) when is_map(running), do: running_status(running)
  defp issue_status(nil, retry) when is_map(retry), do: retry_status(retry)
  defp issue_status(_running, _retry), do: "unknown"

  defp entry_run_id(nil, fallback_identifier), do: fallback_run_id(fallback_identifier, nil)

  defp entry_run_id(entry, fallback_identifier) when is_map(entry) do
    Map.get(entry, :run_id)
    |> present_string_or(fn ->
      Map.get(entry, :session_id)
      |> present_string_or(fn -> fallback_run_id(fallback_identifier || Map.get(entry, :issue_id), Map.get(entry, :attempt)) end)
    end)
  end

  defp fallback_run_id(nil, _attempt), do: nil
  defp fallback_run_id(identifier, nil), do: "#{identifier}:attempt-0"
  defp fallback_run_id(identifier, attempt), do: "#{identifier}:attempt-#{attempt}"

  defp failure_reason(nil), do: nil

  defp failure_reason(entry) when is_map(entry) do
    Map.get(entry, :failure_reason)
    |> present_string_or(fn ->
      if failure_event?(Map.get(entry, :last_codex_event)) do
        Map.get(entry, :error) || reason_from_message(Map.get(entry, :last_codex_message))
      else
        nil
      end
    end)
  end

  defp timeout_reason(nil), do: nil

  defp timeout_reason(entry) when is_map(entry) do
    Map.get(entry, :timeout_reason)
    |> present_string_or(fn ->
      cond do
        Map.get(entry, :last_codex_event) in [:turn_timed_out, "turn_timed_out"] ->
          reason_from_message(Map.get(entry, :last_codex_message))

        timeout_error?(Map.get(entry, :error)) ->
          Map.get(entry, :error)

        true ->
          nil
      end
    end)
  end

  defp log_reference(nil), do: nil

  defp log_reference(entry) when is_map(entry) do
    case Map.get(entry, :log_path) do
      path when is_binary(path) and path != "" ->
        %{label: "runtime log", path: path, url: nil}

      _ ->
        nil
    end
  end

  defp log_references(entries) when is_list(entries) do
    entries
    |> Enum.map(&log_reference/1)
    |> Enum.reject(&is_nil/1)
    |> Enum.uniq()
  end

  defp last_error(running, retry) do
    timeout_reason(running) || failure_reason(running) || timeout_reason(retry) || failure_reason(retry) ||
      (retry && retry.error)
  end

  defp failure_event?(event) do
    event in [
      :turn_failed,
      :malformed,
      :startup_failed,
      :turn_ended_with_error,
      :turn_cancelled,
      "turn_failed",
      "malformed",
      "startup_failed",
      "turn_ended_with_error",
      "turn_cancelled"
    ]
  end

  defp timeout_error?(error) when is_binary(error) do
    normalized = String.downcase(error)
    String.contains?(normalized, "timeout") or String.contains?(normalized, "timed out") or String.contains?(normalized, "stalled")
  end

  defp timeout_error?(_error), do: false

  defp reason_from_message(%{message: %{reason: reason}}), do: reason_to_string(reason)
  defp reason_from_message(%{message: %{"reason" => reason}}), do: reason_to_string(reason)
  defp reason_from_message(%{message: %{payload: %{"error" => %{"message" => message}}}}), do: message
  defp reason_from_message(%{message: %{"payload" => %{"error" => %{"message" => message}}}}), do: message
  defp reason_from_message(%{message: message}) when is_binary(message), do: message
  defp reason_from_message(_message), do: nil

  defp reason_to_string(nil), do: nil
  defp reason_to_string(reason) when is_binary(reason), do: reason
  defp reason_to_string(reason), do: inspect(reason)

  defp present_string_or(value, fallback) when is_function(fallback, 0) do
    if present_string?(value), do: value, else: fallback.()
  end

  defp present_string?(value) when is_binary(value), do: String.trim(value) != ""
  defp present_string?(_value), do: false

  defp polling_payload(nil), do: nil

  defp polling_payload(polling) when is_map(polling) do
    polling
    |> Map.update(:last_success_at, nil, &iso8601/1)
    |> Map.update(:last_error, nil, &polling_error_payload/1)
  end

  defp polling_payload(_polling), do: nil

  defp polling_error_payload(error) when is_map(error) do
    Map.update(error, :at, nil, &iso8601/1)
  end

  defp polling_error_payload(_error), do: nil

  defp due_at_iso8601(due_in_ms) when is_integer(due_in_ms) do
    DateTime.utc_now()
    |> DateTime.add(div(due_in_ms, 1_000), :second)
    |> DateTime.truncate(:second)
    |> DateTime.to_iso8601()
  end

  defp due_at_iso8601(_due_in_ms), do: nil

  defp iso8601(%DateTime{} = datetime) do
    datetime
    |> DateTime.truncate(:second)
    |> DateTime.to_iso8601()
  end

  defp iso8601(_datetime), do: nil
end

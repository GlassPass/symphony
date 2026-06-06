defmodule SymphonyElixir.RuntimeStateFixtures do
  @moduledoc """
  Deterministic observability-only runtime state fixtures for validation.

  These fixtures implement the same GenServer calls as the orchestrator snapshot surface, but never
  poll Linear or dispatch workers. They are intended for dashboard/API parity validation where live
  Linear state cannot be relied on to contain each required runtime row state.
  """

  use GenServer

  alias SymphonyElixir.Workflow

  @fixture_env "SYMPHONY_OBSERVABILITY_FIXTURE"
  @model_id "custom:CLIProxyAPI-Codex-GPT-5.5-0"
  @started_at ~U[2026-06-06 00:00:00Z]

  @type fixture_name :: :runtime_rows | :delegate_revocation
  @type enabled_fixture ::
          :disabled
          | {:ok, fixture_name()}
          | {:error, {:unsupported_observability_fixture, String.t()}}

  @spec enabled_fixture() :: enabled_fixture()
  def enabled_fixture do
    case System.get_env(@fixture_env) do
      value when value in [nil, ""] ->
        :disabled

      value ->
        value
        |> String.trim()
        |> enabled_fixture_for_value()
    end
  end

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    fixture = Keyword.get(opts, :fixture, :runtime_rows)

    GenServer.start_link(__MODULE__, fixture, name: name)
  end

  @spec runtime_rows_snapshot() :: map()
  def runtime_rows_snapshot do
    %{
      running: [queued_entry(), running_entry()],
      retrying: [failed_entry(), timeout_entry()],
      codex_totals: %{input_tokens: 10, output_tokens: 12, total_tokens: 22, seconds_running: 0},
      polling: fixture_polling_payload(:runtime_rows),
      runtime: fixture_runtime_payload(:runtime_rows),
      rate_limits: %{}
    }
  end

  @spec delegate_revocation_snapshot() :: map()
  def delegate_revocation_snapshot do
    %{
      running: [delegate_revocation_queued_entry(), delegate_revocation_running_entry()],
      retrying: [],
      codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
      polling: fixture_polling_payload(:delegate_revocation),
      runtime: fixture_runtime_payload(:delegate_revocation),
      rate_limits: %{}
    }
  end

  @impl true
  def init(:runtime_rows) do
    {:ok, %{fixture: :runtime_rows}}
  end

  def init(:delegate_revocation) do
    {:ok, %{fixture: :delegate_revocation}}
  end

  def init({:error, reason}) do
    {:ok, %{fixture: :error, error: reason}}
  end

  def init(fixture) do
    {:ok, %{fixture: :error, error: {:unsupported_observability_fixture, inspect(fixture)}}}
  end

  @impl true
  def handle_call(:snapshot, _from, %{fixture: :runtime_rows} = state) do
    {:reply, runtime_rows_snapshot(), state}
  end

  def handle_call(:snapshot, _from, %{fixture: :delegate_revocation} = state) do
    {:reply, delegate_revocation_snapshot(), state}
  end

  def handle_call(:snapshot, _from, %{fixture: :error, error: reason} = state) do
    {:reply, fixture_error_snapshot(reason), state}
  end

  def handle_call(:request_refresh, _from, %{fixture: :runtime_rows} = state) do
    {:reply, runtime_rows_refresh_payload(), state}
  end

  def handle_call(:request_refresh, _from, %{fixture: :delegate_revocation} = state) do
    {:reply, delegate_revocation_refresh_payload(), state}
  end

  def handle_call(:request_refresh, _from, %{fixture: :error, error: reason} = state) do
    {:reply, fixture_error_refresh_payload(reason), state}
  end

  defp enabled_fixture_for_value(value) when value in ["runtime_rows", "dashboard_runtime_rows"] do
    {:ok, :runtime_rows}
  end

  defp enabled_fixture_for_value(value)
       when value in ["delegate_revocation", "delegate_revocation_rows", "safe_delegate_revocation"] do
    {:ok, :delegate_revocation}
  end

  defp enabled_fixture_for_value(value), do: {:error, {:unsupported_observability_fixture, value}}

  defp runtime_rows_refresh_payload do
    %{
      queued: false,
      coalesced: false,
      requested_at: DateTime.utc_now(),
      operations: ["fixture:runtime_rows"],
      fixture: %{name: "runtime_rows", mutates_linear: false}
    }
  end

  defp delegate_revocation_refresh_payload do
    %{
      queued: false,
      coalesced: false,
      requested_at: DateTime.utc_now(),
      operations: ["fixture:delegate_revocation"],
      fixture: %{
        name: "delegate_revocation",
        assertion: "VAL-SYMPHONY-024",
        mutates_linear: false,
        protected_shared_issues: ["DEV-241", "DEV-300"]
      }
    }
  end

  defp fixture_error_refresh_payload(reason) do
    %{
      queued: false,
      coalesced: false,
      requested_at: DateTime.utc_now(),
      operations: ["fixture:error"],
      fixture: %{error: inspect(reason), mutates_linear: false}
    }
  end

  defp fixture_error_snapshot(reason) do
    %{
      running: [],
      retrying: [],
      codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
      polling: fixture_polling_payload(:runtime_rows),
      runtime:
        Map.put(fixture_runtime_payload(:runtime_rows), :configuration_error, %{
          type: :observability_fixture_error,
          message: "Unsupported #{@fixture_env}: #{inspect(reason)}",
          reason: inspect(reason),
          at: DateTime.utc_now()
        }),
      rate_limits: %{}
    }
  end

  defp fixture_polling_payload(:runtime_rows) do
    %{
      enabled?: false,
      checking?: false,
      next_poll_in_ms: nil,
      poll_interval_ms: nil,
      last_success_at: @started_at,
      last_error: nil,
      manual_refresh: %{method: "POST", path: "/api/v1/refresh"},
      routing: %{
        tracker: "fixture",
        mode: "observability_fixture",
        source: "observability_fixture",
        scope: %{kind: :fixture, key: "VAL-SYMPHONY-022"},
        active_states: ["queued", "running", "failed", "timed_out"],
        terminal_states: []
      }
    }
  end

  defp fixture_polling_payload(:delegate_revocation) do
    %{
      enabled?: false,
      checking?: false,
      next_poll_in_ms: nil,
      poll_interval_ms: nil,
      last_success_at: @started_at,
      last_error: nil,
      manual_refresh: %{method: "POST", path: "/api/v1/refresh"},
      routing: %{
        tracker: "fixture",
        mode: "delegate",
        source: "delegate_revocation_fixture",
        scope: %{kind: :fixture, key: "VAL-SYMPHONY-024"},
        active_states: ["Planning", "In Progress"],
        terminal_states: [],
        protected_shared_issues: ["DEV-241", "DEV-300"],
        mutates_linear: false
      }
    }
  end

  defp fixture_runtime_payload(:runtime_rows) do
    %{
      service_cwd: File.cwd!(),
      workflow_path: Workflow.workflow_file_path(),
      runtime_adapter: "droid",
      codex_command: nil,
      droid_command: "droid",
      droid_model: @model_id,
      droid_auto: "high",
      worker_ssh_hosts: ["fixture://observability"],
      branch: "fixture/runtime_rows",
      commit: "fixture-runtime-rows",
      fixture: %{
        name: "runtime_rows",
        assertion: "VAL-SYMPHONY-022",
        mutates_linear: false,
        source: "symphony_runtime_state_fixtures"
      }
    }
  end

  defp fixture_runtime_payload(:delegate_revocation) do
    %{
      service_cwd: File.cwd!(),
      workflow_path: Workflow.workflow_file_path(),
      runtime_adapter: "droid",
      codex_command: nil,
      droid_command: "droid",
      droid_model: @model_id,
      droid_auto: "high",
      worker_ssh_hosts: ["fixture://delegate-revocation"],
      branch: "fixture/delegate_revocation",
      commit: "fixture-delegate-revocation",
      fixture: %{
        name: "delegate_revocation",
        assertion: "VAL-SYMPHONY-024",
        mutates_linear: false,
        protected_shared_issues: ["DEV-241", "DEV-300"],
        cleanup: "synthetic fixture only; no shared Linear card delegation, status, branch, workspace, or evidence state is mutated",
        source: "symphony_runtime_state_fixtures"
      }
    }
  end

  defp queued_entry do
    %{
      issue_id: "fixture-runtime-state-queued",
      identifier: "VAL-022-QUEUED",
      state: "Planning",
      phase: "planning",
      status: "queued",
      runtime_adapter: "droid",
      model_id: @model_id,
      worker_host: "fixture://observability",
      workspace_path: "/tmp/symphony/runtime-fixtures/queued",
      session_id: nil,
      run_id: "fixture-queued-run-id",
      turn_count: 0,
      log_path: "/tmp/symphony/runtime-fixtures/logs/queued.log",
      codex_app_server_pid: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      routing: row_routing(),
      started_at: @started_at,
      runtime_seconds: 0
    }
  end

  defp running_entry do
    %{
      issue_id: "fixture-runtime-state-running",
      identifier: "VAL-022-RUNNING",
      state: "In Progress",
      phase: "implementation",
      status: "running",
      runtime_adapter: "droid",
      model_id: @model_id,
      worker_host: "fixture://observability",
      workspace_path: "/tmp/symphony/runtime-fixtures/running",
      session_id: "fixture-running-session",
      run_id: "fixture-running-run-id",
      turn_count: 3,
      log_path: "/tmp/symphony/runtime-fixtures/logs/running.log",
      codex_app_server_pid: nil,
      last_codex_message: "fixture runtime is running",
      last_codex_timestamp: @started_at,
      last_codex_event: :notification,
      codex_input_tokens: 10,
      codex_output_tokens: 12,
      codex_total_tokens: 22,
      routing: row_routing(),
      started_at: @started_at,
      runtime_seconds: 180
    }
  end

  defp delegate_revocation_queued_entry do
    %{
      issue_id: "fixture-delegate-revocation-queued",
      identifier: "VAL-024-QUEUED",
      state: "Planning",
      phase: "planning",
      status: "routing_blocked",
      runtime_adapter: "droid",
      model_id: @model_id,
      worker_host: "fixture://delegate-revocation",
      workspace_path: "fixture://no-workspace-created",
      session_id: nil,
      run_id: "fixture-delegate-revocation-queued-run-id",
      turn_count: 0,
      log_path: "/tmp/symphony/delegate-revocation-fixtures/logs/queued-routing-blocked.log",
      codex_app_server_pid: nil,
      last_codex_message: "routing-blocked before dispatch: GP Agent delegate removed; no workspace, branch, PR, status, workpad, or evidence mutation started",
      last_codex_timestamp: @started_at,
      last_codex_event: :routing_blocked,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      routing:
        delegate_revocation_routing(
          :removed,
          nil,
          "GP Agent delegation was removed before the queued issue dispatched"
        ),
      started_at: @started_at,
      runtime_seconds: 0,
      failure_reason: "routing-blocked: GP Agent delegate missing before dispatch",
      timeout_reason: nil,
      exit_code: nil,
      duration_ms: nil,
      droid_command: nil,
      droid_argv: nil,
      execution_identity: nil,
      branch: nil
    }
  end

  defp delegate_revocation_running_entry do
    %{
      issue_id: "fixture-delegate-revocation-running",
      identifier: "VAL-024-RUNNING",
      state: "In Progress",
      phase: "implementation",
      status: "stopped",
      runtime_adapter: "droid",
      model_id: @model_id,
      worker_host: "fixture://delegate-revocation",
      workspace_path: "/tmp/symphony/delegate-revocation-fixtures/running",
      session_id: "fixture-delegate-revocation-running-session",
      run_id: "fixture-delegate-revocation-running-run-id",
      turn_count: 1,
      log_path: "/tmp/symphony/delegate-revocation-fixtures/logs/running-stopped.log",
      codex_app_server_pid: nil,
      last_codex_message: "stopped active worker before handoff: GP Agent delegate retargeted to fixture-other-agent; no status, PR, workpad, or evidence update followed revocation",
      last_codex_timestamp: @started_at,
      last_codex_event: :routing_blocked,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      routing:
        delegate_revocation_routing(
          :retargeted,
          "fixture-other-agent",
          "Issue delegate was retargeted away from GP Agent during the running phase"
        ),
      started_at: @started_at,
      runtime_seconds: 60,
      failure_reason: "routing-blocked: delegate mismatch expected fixture-gp-agent but found fixture-other-agent",
      timeout_reason: nil,
      exit_code: nil,
      duration_ms: 60_000,
      droid_command: "droid",
      droid_argv: fixture_droid_argv("/tmp/symphony/delegate-revocation-fixtures/running"),
      execution_identity:
        fixture_execution_identity(
          "VAL-024-RUNNING",
          "fixture-delegate-revocation-running-run-id"
        ),
      branch: "fixture/delegate-revocation-running"
    }
  end

  defp failed_entry do
    %{
      issue_id: "fixture-runtime-state-failed",
      identifier: "VAL-022-FAILED",
      attempt: 1,
      due_in_ms: 1_000,
      error: "agent exited after Droid failure",
      phase: "implementation",
      status: "failed",
      runtime_adapter: "droid",
      model_id: @model_id,
      session_id: "fixture-failed-session",
      run_id: "fixture-failed-run-id",
      worker_host: "fixture://observability",
      workspace_path: "/tmp/symphony/runtime-fixtures/failed",
      failure_reason: "droid exec exited 42",
      timeout_reason: nil,
      log_path: "/tmp/symphony/runtime-fixtures/logs/failed.log",
      exit_code: 42,
      duration_ms: 987,
      routing: row_routing(),
      droid_command: "droid",
      droid_argv: fixture_droid_argv("/tmp/symphony/runtime-fixtures/failed"),
      execution_identity: fixture_execution_identity("VAL-022-FAILED", "fixture-failed-run-id"),
      branch: "gp-agent/VAL-022-FAILED"
    }
  end

  defp timeout_entry do
    %{
      issue_id: "fixture-runtime-state-timeout",
      identifier: "VAL-022-TIMEOUT",
      attempt: 2,
      due_in_ms: 2_000,
      error: "Droid stalled during QA",
      phase: "qa",
      status: "timed_out",
      runtime_adapter: "droid",
      model_id: @model_id,
      session_id: "fixture-timeout-session",
      run_id: "fixture-timeout-run-id",
      worker_host: "fixture://observability",
      workspace_path: "/tmp/symphony/runtime-fixtures/timeout",
      failure_reason: nil,
      timeout_reason: "stall timeout after 600000ms",
      log_path: "/tmp/symphony/runtime-fixtures/logs/timeout.log",
      exit_code: nil,
      duration_ms: 600_000,
      routing: row_routing(),
      droid_command: "droid",
      droid_argv: fixture_droid_argv("/tmp/symphony/runtime-fixtures/timeout"),
      execution_identity: fixture_execution_identity("VAL-022-TIMEOUT", "fixture-timeout-run-id"),
      branch: "gp-agent/VAL-022-TIMEOUT"
    }
  end

  defp row_routing do
    %{
      assigned_to_worker: true,
      assignee_id: nil,
      delegate_id: "fixture-gp-agent",
      mode: "fixture",
      source: "observability_fixture"
    }
  end

  defp delegate_revocation_routing(kind, delegate_id, reason) do
    %{
      assigned_to_worker: false,
      assignee_id: nil,
      delegate_id: delegate_id,
      previous_delegate_id: "fixture-gp-agent",
      mode: "delegate",
      source: "delegate_revocation_fixture",
      revoked: true,
      revocation: %{
        kind: kind,
        reason: reason,
        stopped_before_mutation: true,
        mutation_surfaces: %{
          linear_status: false,
          workpad: false,
          branch: false,
          workspace: false,
          pr: false,
          evidence: false
        },
        protected_shared_issues: ["DEV-241", "DEV-300"]
      }
    }
  end

  defp fixture_droid_argv(workspace_path) do
    [
      "exec",
      "--cwd",
      workspace_path,
      "--output-format",
      "json",
      "--model",
      @model_id,
      "[fixture prompt redacted]"
    ]
  end

  defp fixture_execution_identity(issue_identifier, run_id) do
    %{
      whoami: "gp-agent",
      home: "/Users/gp-agent",
      pwd: "/tmp/symphony/runtime-fixtures/#{String.downcase(issue_identifier)}",
      gp_instance: "11",
      issue_identifier: issue_identifier,
      run_id: run_id,
      droid_path: "/Users/gp-agent/.local/bin/droid",
      process_owner: "gp-agent"
    }
  end
end

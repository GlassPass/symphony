defmodule SymphonyElixir.Orchestrator do
  @moduledoc """
  Polls Linear and dispatches repository copies to runtime-backed workers.
  """

  use GenServer
  require Logger
  import Bitwise, only: [<<<: 2]

  alias SymphonyElixir.{AgentRunner, Config, Runtime, StatusDashboard, Tracker, Workflow, Workspace}
  alias SymphonyElixir.Config.Schema
  alias SymphonyElixir.Linear.Issue
  alias SymphonyElixir.Tracker.IssueFilter

  @continuation_retry_delay_ms 1_000
  @failure_retry_base_ms 10_000
  @default_poll_interval_ms 30_000
  @default_max_concurrent_agents 10
  @default_max_retry_backoff_ms 300_000
  # Slightly above the dashboard render interval so "checking now…" can render.
  @poll_transition_render_delay_ms 20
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
  @empty_codex_totals %{
    input_tokens: 0,
    output_tokens: 0,
    total_tokens: 0,
    seconds_running: 0
  }

  defmodule State do
    @moduledoc """
    Runtime state for the orchestrator polling loop.
    """

    defstruct [
      :poll_interval_ms,
      :max_concurrent_agents,
      :next_poll_due_at_ms,
      :poll_check_in_progress,
      :tick_timer_ref,
      :tick_token,
      :last_poll_success_at,
      :last_poll_error,
      :last_poll_error_at,
      :config,
      :configuration_error,
      :configuration_error_at,
      running: %{},
      completed: MapSet.new(),
      claimed: MapSet.new(),
      retry_attempts: %{},
      codex_totals: nil,
      codex_rate_limits: nil
    ]
  end

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @impl true
  def init(_opts) do
    now_ms = System.monotonic_time(:millisecond)
    {config, configuration_error, configuration_error_at} = load_config_snapshot()

    state = %State{
      poll_interval_ms: config_poll_interval_ms(config),
      max_concurrent_agents: config_max_concurrent_agents(config),
      next_poll_due_at_ms: now_ms,
      poll_check_in_progress: false,
      tick_timer_ref: nil,
      tick_token: nil,
      config: config,
      configuration_error: configuration_error,
      configuration_error_at: configuration_error_at,
      codex_totals: @empty_codex_totals,
      codex_rate_limits: nil
    }

    run_terminal_workspace_cleanup(config)
    state = schedule_tick(state, 0)

    {:ok, state}
  end

  @impl true
  def handle_info({:tick, tick_token}, %{tick_token: tick_token} = state)
      when is_reference(tick_token) do
    state = refresh_runtime_config(state)

    state = %{
      state
      | poll_check_in_progress: true,
        next_poll_due_at_ms: nil,
        tick_timer_ref: nil,
        tick_token: nil
    }

    notify_dashboard()
    :ok = schedule_poll_cycle_start()
    {:noreply, state}
  end

  def handle_info({:tick, _tick_token}, state), do: {:noreply, state}

  def handle_info(:tick, state) do
    state = refresh_runtime_config(state)

    state = %{
      state
      | poll_check_in_progress: true,
        next_poll_due_at_ms: nil,
        tick_timer_ref: nil,
        tick_token: nil
    }

    notify_dashboard()
    :ok = schedule_poll_cycle_start()
    {:noreply, state}
  end

  def handle_info(:run_poll_cycle, state) do
    state = refresh_runtime_config(state)
    state = maybe_dispatch(state)
    state = schedule_tick(state, state.poll_interval_ms)
    state = %{state | poll_check_in_progress: false}

    notify_dashboard()
    {:noreply, state}
  end

  def handle_info(
        {:DOWN, ref, :process, _pid, reason},
        %{running: running} = state
      ) do
    case find_issue_id_for_ref(running, ref) do
      nil ->
        {:noreply, state}

      issue_id ->
        state = process_agent_down(state, issue_id, reason)
        notify_dashboard()
        {:noreply, state}
    end
  end

  def handle_info({:worker_runtime_info, issue_id, runtime_info}, %{running: running} = state)
      when is_binary(issue_id) and is_map(runtime_info) do
    case Map.get(running, issue_id) do
      nil ->
        {:noreply, state}

      running_entry ->
        updated_running_entry =
          running_entry
          |> maybe_put_runtime_value(:worker_host, runtime_info[:worker_host])
          |> maybe_put_runtime_value(:workspace_path, runtime_info[:workspace_path])
          |> maybe_put_runtime_value(:runtime_adapter, runtime_info[:runtime_adapter])

        notify_dashboard()
        {:noreply, %{state | running: Map.put(running, issue_id, updated_running_entry)}}
    end
  end

  def handle_info(
        {:codex_worker_update, issue_id, %{event: _, timestamp: _} = update},
        %{running: running} = state
      ) do
    case Map.get(running, issue_id) do
      nil ->
        {:noreply, state}

      running_entry ->
        {updated_running_entry, token_delta} = integrate_codex_update(running_entry, update)

        state =
          state
          |> apply_codex_token_delta(token_delta)
          |> apply_codex_rate_limits(update)

        notify_dashboard()
        {:noreply, %{state | running: Map.put(running, issue_id, updated_running_entry)}}
    end
  end

  def handle_info({:codex_worker_update, _issue_id, _update}, state), do: {:noreply, state}

  def handle_info({:retry_issue, issue_id, retry_token}, state) do
    state = refresh_runtime_config(state)

    result =
      case pop_retry_attempt_state(state, issue_id, retry_token) do
        {:ok, attempt, metadata, state} -> handle_retry_issue(state, issue_id, attempt, metadata)
        :missing -> {:noreply, state}
      end

    notify_dashboard()
    result
  end

  def handle_info({:retry_issue, _issue_id}, state), do: {:noreply, state}

  def handle_info(msg, state) do
    Logger.debug("Orchestrator ignored message: #{inspect(msg)}")
    {:noreply, state}
  end

  defp process_agent_down(state, issue_id, reason) do
    {running_entry, state} = pop_running_entry(state, issue_id)
    state = record_session_completion_totals(state, running_entry)
    session_id = running_entry_session_id(running_entry)

    state = schedule_agent_down_retry(state, issue_id, running_entry, reason, session_id)

    Logger.info("Agent task finished for issue_id=#{issue_id} session_id=#{session_id} reason=#{inspect(reason)}")

    state
  end

  defp schedule_agent_down_retry(state, issue_id, running_entry, :normal, session_id) do
    if terminal_planning_spec_completion?(running_entry) do
      Logger.info("Agent task completed for issue_id=#{issue_id} session_id=#{session_id} after terminal Planning spec completion; suppressing active-state continuation check")

      complete_issue(state, issue_id)
    else
      Logger.info("Agent task completed for issue_id=#{issue_id} session_id=#{session_id}; scheduling active-state continuation check")

      state
      |> complete_issue(issue_id)
      |> schedule_issue_retry(
        issue_id,
        1,
        retry_metadata_from_running(running_entry, %{delay_type: :continuation}, state.config)
      )
    end
  end

  defp schedule_agent_down_retry(state, issue_id, running_entry, reason, session_id) do
    Logger.warning("Agent task exited for issue_id=#{issue_id} session_id=#{session_id} reason=#{inspect(reason)}; scheduling retry")

    error = "agent exited: #{inspect(reason)}"

    schedule_issue_retry(
      state,
      issue_id,
      next_retry_attempt_from_running(running_entry),
      retry_metadata_from_running(
        running_entry,
        %{
          error: error,
          failure_reason: retry_failure_reason_from_running(running_entry, error)
        },
        state.config
      )
    )
  end

  defp terminal_planning_spec_completion?(running_entry) when is_map(running_entry) do
    planning_spec_complete?(running_entry) and
      (planning_phase?(Map.get(running_entry, :phase)) or planning_issue?(Map.get(running_entry, :issue)))
  end

  defp terminal_planning_spec_completion?(_running_entry), do: false

  defp planning_spec_complete?(running_entry) when is_map(running_entry) do
    Map.get(running_entry, :planning_spec_complete) == true or
      Map.get(running_entry, "planning_spec_complete") == true
  end

  defp planning_phase?(phase) when is_binary(phase), do: normalize_issue_state(phase) == "planning"
  defp planning_phase?(_phase), do: false

  defp planning_issue?(%Issue{} = issue), do: runtime_phase_for_issue(issue) == "planning"
  defp planning_issue?(_issue), do: false

  defp maybe_dispatch(%State{} = state) do
    if configuration_error?(state) do
      log_poll_error(state.configuration_error)
      record_poll_error(state, state.configuration_error)
    else
      do_maybe_dispatch(state)
    end
  end

  defp do_maybe_dispatch(%State{} = state) do
    state = reconcile_running_issues(state)

    with :ok <- validate_state_config(state),
         {:ok, issues} <- Tracker.fetch_candidate_issues() do
      state = record_poll_success(state)

      if available_slots(state) > 0 do
        choose_issues(issues, state)
      else
        state
      end
    else
      {:error, reason} ->
        log_poll_error(reason)
        record_poll_error(state, reason)
    end
  end

  defp log_poll_error(:missing_linear_api_token) do
    Logger.error("Linear API token missing in WORKFLOW.md")
  end

  defp log_poll_error(:missing_linear_project_slug) do
    Logger.error("Linear project slug missing in WORKFLOW.md")
  end

  defp log_poll_error(:missing_linear_issue_scope) do
    Logger.error("Linear project_slug or team_key missing in WORKFLOW.md")
  end

  defp log_poll_error(:missing_tracker_kind), do: Logger.error("Tracker kind missing in WORKFLOW.md")

  defp log_poll_error(:missing_runtime_adapter), do: Logger.error("Runtime adapter missing in WORKFLOW.md")

  defp log_poll_error(:missing_valid_workflow_config),
    do: Logger.error("No valid WORKFLOW.md config has been loaded")

  defp log_poll_error({:unsupported_tracker_kind, kind}) do
    Logger.error("Unsupported tracker kind in WORKFLOW.md: #{inspect(kind)}")
  end

  defp log_poll_error({:unsupported_runtime_adapter, adapter}) do
    Logger.error("Unsupported runtime adapter in WORKFLOW.md: #{inspect(adapter)}")
  end

  defp log_poll_error({:invalid_workflow_config, message}) do
    Logger.error("Invalid WORKFLOW.md config: #{message}")
  end

  defp log_poll_error({:missing_workflow_file, path, reason}) do
    Logger.error("Missing WORKFLOW.md at #{path}: #{inspect(reason)}")
  end

  defp log_poll_error(:workflow_front_matter_not_a_map) do
    Logger.error("Failed to parse WORKFLOW.md: workflow front matter must decode to a map")
  end

  defp log_poll_error({:workflow_parse_error, reason}) do
    Logger.error("Failed to parse WORKFLOW.md: #{inspect(reason)}")
  end

  defp log_poll_error(reason), do: Logger.error("Failed to fetch from Linear: #{inspect(reason)}")

  defp record_poll_success(%State{} = state) do
    %{state | last_poll_success_at: DateTime.utc_now()}
  end

  defp record_poll_error(%State{} = state, reason) do
    %{state | last_poll_error: reason, last_poll_error_at: DateTime.utc_now()}
  end

  defp load_config_snapshot do
    case Config.settings() do
      {:ok, config} ->
        {config, nil, nil}

      {:error, reason} ->
        Logger.error("Workflow configuration is invalid at orchestrator startup: #{Config.format_config_error(reason)}")
        {nil, reason, DateTime.utc_now()}
    end
  end

  defp validate_state_config(%State{config: nil, configuration_error: reason}) when not is_nil(reason),
    do: {:error, reason}

  defp validate_state_config(%State{config: nil}), do: {:error, :missing_valid_workflow_config}
  defp validate_state_config(%State{config: config}), do: Config.validate(config)

  defp configuration_error?(%State{configuration_error: nil}), do: false
  defp configuration_error?(%State{}), do: true

  defp configuration_error_at(%State{configuration_error: existing_reason, configuration_error_at: at}, reason)
       when existing_reason == reason and not is_nil(at),
       do: at

  defp configuration_error_at(_state, _reason), do: DateTime.utc_now()

  defp configuration_error_retry_metadata(reason) do
    message = "configuration error: #{Config.format_config_error(reason)}"

    %{
      error: message,
      failure_reason: message,
      timeout_reason: nil,
      status: "failed"
    }
  end

  defp configuration_error_payload(%State{configuration_error: nil}), do: nil

  defp configuration_error_payload(%State{configuration_error: reason, configuration_error_at: at}) do
    %{
      type: :configuration_error,
      message: Config.format_config_error(reason),
      reason: inspect(reason),
      at: at
    }
  end

  defp reconcile_running_issues(%State{} = state) do
    state = reconcile_stalled_running_issues(state)
    running_ids = Map.keys(state.running)
    config = state.config

    if running_ids == [] do
      state
    else
      case Tracker.fetch_issue_states_by_ids(running_ids) do
        {:ok, issues} ->
          issues
          |> reconcile_running_issue_states(
            state,
            active_state_set(config),
            terminal_state_set(config)
          )
          |> reconcile_missing_running_issue_ids(running_ids, issues)

        {:error, reason} ->
          Logger.debug("Failed to refresh running issue states: #{inspect(reason)}; keeping active workers")

          state
      end
    end
  end

  @doc false
  @spec reconcile_issue_states_for_test([Issue.t()], term()) :: term()
  def reconcile_issue_states_for_test(issues, %State{} = state) when is_list(issues) do
    reconcile_running_issue_states(issues, state, active_state_set(state.config), terminal_state_set(state.config))
  end

  def reconcile_issue_states_for_test(issues, state) when is_list(issues) do
    reconcile_running_issue_states(issues, state, active_state_set(), terminal_state_set())
  end

  @doc false
  @spec should_dispatch_issue_for_test(Issue.t(), term()) :: boolean()
  def should_dispatch_issue_for_test(%Issue{} = issue, %State{} = state) do
    should_dispatch_issue?(issue, state, active_state_set(state.config), terminal_state_set(state.config))
  end

  @doc false
  @spec revalidate_issue_for_dispatch_for_test(Issue.t(), ([String.t()] -> term())) ::
          {:ok, Issue.t()} | {:skip, Issue.t() | :missing} | {:error, term()}
  def revalidate_issue_for_dispatch_for_test(%Issue{} = issue, issue_fetcher)
      when is_function(issue_fetcher, 1) do
    revalidate_issue_for_dispatch(issue, issue_fetcher, terminal_state_set())
  end

  @doc false
  @spec sort_issues_for_dispatch_for_test([Issue.t()]) :: [Issue.t()]
  def sort_issues_for_dispatch_for_test(issues) when is_list(issues) do
    sort_issues_for_dispatch(issues)
  end

  @doc false
  @spec select_worker_host_for_test(term(), String.t() | nil) :: String.t() | nil | :no_worker_capacity
  def select_worker_host_for_test(%State{} = state, preferred_worker_host) do
    select_worker_host(state, preferred_worker_host)
  end

  defp reconcile_running_issue_states([], state, _active_states, _terminal_states), do: state

  defp reconcile_running_issue_states([issue | rest], state, active_states, terminal_states) do
    reconcile_running_issue_states(
      rest,
      reconcile_issue_state(issue, state, active_states, terminal_states),
      active_states,
      terminal_states
    )
  end

  defp reconcile_issue_state(%Issue{} = issue, state, active_states, terminal_states) do
    cond do
      terminal_issue_state?(issue.state, terminal_states) ->
        Logger.info("Issue moved to terminal state: #{issue_context(issue)} state=#{issue.state}; stopping active agent")

        terminate_running_issue(state, issue.id, true)

      !issue_routable_to_worker?(issue) ->
        Logger.info("Issue no longer routed to this worker: #{issue_context(issue)} assignee=#{inspect(issue.assignee_id)} delegate=#{inspect(issue.delegate_id)}; stopping active agent")

        terminate_running_issue(state, issue.id, false)

      active_issue_state?(issue.state, active_states) ->
        refresh_running_issue_state(state, issue)

      true ->
        Logger.info("Issue moved to non-active state: #{issue_context(issue)} state=#{issue.state}; stopping active agent")

        terminate_running_issue(state, issue.id, false)
    end
  end

  defp reconcile_issue_state(_issue, state, _active_states, _terminal_states), do: state

  defp reconcile_missing_running_issue_ids(%State{} = state, requested_issue_ids, issues)
       when is_list(requested_issue_ids) and is_list(issues) do
    visible_issue_ids =
      issues
      |> Enum.flat_map(fn
        %Issue{id: issue_id} when is_binary(issue_id) -> [issue_id]
        _ -> []
      end)
      |> MapSet.new()

    Enum.reduce(requested_issue_ids, state, fn issue_id, state_acc ->
      if MapSet.member?(visible_issue_ids, issue_id) do
        state_acc
      else
        log_missing_running_issue(state_acc, issue_id)
        terminate_running_issue(state_acc, issue_id, false)
      end
    end)
  end

  defp reconcile_missing_running_issue_ids(state, _requested_issue_ids, _issues), do: state

  defp log_missing_running_issue(%State{} = state, issue_id) when is_binary(issue_id) do
    case Map.get(state.running, issue_id) do
      %{identifier: identifier} ->
        Logger.info("Issue no longer visible during running-state refresh: issue_id=#{issue_id} issue_identifier=#{identifier}; stopping active agent")

      _ ->
        Logger.info("Issue no longer visible during running-state refresh: issue_id=#{issue_id}; stopping active agent")
    end
  end

  defp log_missing_running_issue(_state, _issue_id), do: :ok

  defp refresh_running_issue_state(%State{} = state, %Issue{} = issue) do
    case Map.get(state.running, issue.id) do
      %{issue: _} = running_entry ->
        %{state | running: Map.put(state.running, issue.id, %{running_entry | issue: issue})}

      _ ->
        state
    end
  end

  defp terminate_running_issue(%State{} = state, issue_id, cleanup_workspace) do
    case Map.get(state.running, issue_id) do
      nil ->
        release_issue_claim(state, issue_id)

      %{pid: pid, ref: ref, identifier: identifier} = running_entry ->
        state = record_session_completion_totals(state, running_entry)
        worker_host = Map.get(running_entry, :worker_host)

        stop_runtime_session(running_entry)

        if is_pid(pid) do
          terminate_task(pid)
        end

        run_after_run_finalizer(running_entry)

        if cleanup_workspace do
          cleanup_issue_workspace(identifier, worker_host)
        end

        if is_reference(ref) do
          Process.demonitor(ref, [:flush])
        end

        %{
          state
          | running: Map.delete(state.running, issue_id),
            claimed: MapSet.delete(state.claimed, issue_id),
            retry_attempts: Map.delete(state.retry_attempts, issue_id)
        }

      _ ->
        release_issue_claim(state, issue_id)
    end
  end

  defp stop_runtime_session(%{runtime_adapter: "droid"} = running_entry) do
    Runtime.stop_session(running_entry)
  rescue
    error ->
      Logger.debug("Failed to stop Droid runtime session during task teardown: #{Exception.message(error)}")
      :ok
  catch
    kind, reason ->
      Logger.debug("Failed to stop Droid runtime session during task teardown: #{inspect({kind, reason})}")
      :ok
  end

  defp stop_runtime_session(_running_entry), do: :ok

  defp run_after_run_finalizer(%{workspace_path: workspace_path} = running_entry)
       when is_binary(workspace_path) do
    Workspace.run_after_run_hook(
      workspace_path,
      Map.get(running_entry, :issue) || Map.get(running_entry, :identifier),
      Map.get(running_entry, :worker_host)
    )
  rescue
    error ->
      Logger.debug("Failed to run after_run finalizer during task teardown: #{Exception.message(error)}")
      :ok
  catch
    kind, reason ->
      Logger.debug("Failed to run after_run finalizer during task teardown: #{inspect({kind, reason})}")
      :ok
  end

  defp run_after_run_finalizer(_running_entry), do: :ok

  defp reconcile_stalled_running_issues(%State{} = state) do
    timeout_ms = config_runtime_stall_timeout_ms(state.config)

    cond do
      timeout_ms <= 0 ->
        state

      map_size(state.running) == 0 ->
        state

      true ->
        now = DateTime.utc_now()

        Enum.reduce(state.running, state, fn {issue_id, running_entry}, state_acc ->
          restart_stalled_issue(state_acc, issue_id, running_entry, now, timeout_ms)
        end)
    end
  end

  defp restart_stalled_issue(state, issue_id, running_entry, now, timeout_ms) do
    elapsed_ms = stall_elapsed_ms(running_entry, now)

    if is_integer(elapsed_ms) and elapsed_ms > timeout_ms do
      identifier = Map.get(running_entry, :identifier, issue_id)
      session_id = running_entry_session_id(running_entry)

      Logger.warning("Issue stalled: issue_id=#{issue_id} issue_identifier=#{identifier} session_id=#{session_id} elapsed_ms=#{elapsed_ms}; restarting with backoff")

      next_attempt = next_retry_attempt_from_running(running_entry)

      state
      |> terminate_running_issue(issue_id, false)
      |> schedule_issue_retry(issue_id, next_attempt, %{
        identifier: identifier,
        error: "stalled for #{elapsed_ms}ms without runtime activity",
        worker_host: Map.get(running_entry, :worker_host),
        workspace_path: Map.get(running_entry, :workspace_path),
        runtime_adapter: Map.get(running_entry, :runtime_adapter),
        model_id: Map.get(running_entry, :model_id),
        log_path: Map.get(running_entry, :log_path),
        duration_ms: elapsed_ms,
        session_id: Map.get(running_entry, :session_id),
        droid_command: Map.get(running_entry, :droid_command),
        droid_argv: Map.get(running_entry, :droid_argv),
        execution_identity: Map.get(running_entry, :execution_identity),
        branch: Map.get(running_entry, :branch),
        phase: Map.get(running_entry, :phase) || runtime_phase_for_issue(Map.get(running_entry, :issue)),
        routing: Map.get(running_entry, :routing) || issue_routing_payload(Map.get(running_entry, :issue), state.config),
        failure_reason: Map.get(running_entry, :failure_reason),
        timeout_reason: Map.get(running_entry, :timeout_reason) || "stalled for #{elapsed_ms}ms without runtime activity"
      })
    else
      state
    end
  end

  defp stall_elapsed_ms(running_entry, now) do
    running_entry
    |> last_activity_timestamp()
    |> case do
      %DateTime{} = timestamp ->
        max(0, DateTime.diff(now, timestamp, :millisecond))

      _ ->
        nil
    end
  end

  defp last_activity_timestamp(running_entry) when is_map(running_entry) do
    Map.get(running_entry, :last_codex_timestamp) || Map.get(running_entry, :started_at)
  end

  defp last_activity_timestamp(_running_entry), do: nil

  defp terminate_task(pid) when is_pid(pid) do
    case Task.Supervisor.terminate_child(SymphonyElixir.TaskSupervisor, pid) do
      :ok ->
        :ok

      {:error, :not_found} ->
        Process.exit(pid, :shutdown)
    end
  end

  defp terminate_task(_pid), do: :ok

  defp choose_issues(issues, state) do
    active_states = active_state_set()
    terminal_states = terminal_state_set()

    issues
    |> sort_issues_for_dispatch()
    |> Enum.reduce(state, fn issue, state_acc ->
      if should_dispatch_issue?(issue, state_acc, active_states, terminal_states) do
        dispatch_issue(state_acc, issue)
      else
        state_acc
      end
    end)
  end

  defp sort_issues_for_dispatch(issues) when is_list(issues) do
    Enum.sort_by(issues, fn
      %Issue{} = issue ->
        {priority_rank(issue.priority), issue_created_at_sort_key(issue), issue.identifier || issue.id || ""}

      _ ->
        {priority_rank(nil), issue_created_at_sort_key(nil), ""}
    end)
  end

  defp priority_rank(priority) when is_integer(priority) and priority in 1..4, do: priority
  defp priority_rank(_priority), do: 5

  defp issue_created_at_sort_key(%Issue{created_at: %DateTime{} = created_at}) do
    DateTime.to_unix(created_at, :microsecond)
  end

  defp issue_created_at_sort_key(%Issue{}), do: 9_223_372_036_854_775_807
  defp issue_created_at_sort_key(_issue), do: 9_223_372_036_854_775_807

  defp should_dispatch_issue?(
         %Issue{} = issue,
         %State{running: running, claimed: claimed} = state,
         active_states,
         terminal_states
       ) do
    candidate_issue?(issue, active_states, terminal_states) and
      !todo_issue_blocked_by_non_terminal?(issue, terminal_states) and
      !MapSet.member?(claimed, issue.id) and
      !Map.has_key?(running, issue.id) and
      available_slots(state) > 0 and
      state_slots_available?(issue, state) and
      worker_slots_available?(state)
  end

  defp should_dispatch_issue?(_issue, _state, _active_states, _terminal_states), do: false

  defp state_slots_available?(%Issue{state: issue_state}, %State{running: running, config: config}) when is_map(running) do
    limit = config_max_concurrent_agents_for_state(config, issue_state)
    used = running_issue_count_for_state(running, issue_state)
    limit > used
  end

  defp state_slots_available?(_issue, _state), do: false

  defp running_issue_count_for_state(running, issue_state) when is_map(running) do
    normalized_state = normalize_issue_state(issue_state)

    Enum.count(running, fn
      {_id, %{issue: %Issue{state: state_name}}} ->
        normalize_issue_state(state_name) == normalized_state

      _ ->
        false
    end)
  end

  defp candidate_issue?(
         %Issue{
           id: id,
           identifier: identifier,
           title: title,
           state: state_name
         } = issue,
         active_states,
         terminal_states
       )
       when is_binary(id) and is_binary(identifier) and is_binary(title) and is_binary(state_name) do
    issue_routable_to_worker?(issue) and
      active_issue_state?(state_name, active_states) and
      !terminal_issue_state?(state_name, terminal_states)
  end

  defp candidate_issue?(_issue, _active_states, _terminal_states), do: false

  defp issue_routable_to_worker?(%Issue{assigned_to_worker: assigned_to_worker})
       when is_boolean(assigned_to_worker),
       do: assigned_to_worker

  defp issue_routable_to_worker?(_issue), do: true

  defp todo_issue_blocked_by_non_terminal?(
         %Issue{state: issue_state, blocked_by: blockers},
         terminal_states
       )
       when is_binary(issue_state) and is_list(blockers) do
    normalize_issue_state(issue_state) == "todo" and
      Enum.any?(blockers, fn
        %{state: blocker_state} when is_binary(blocker_state) ->
          !terminal_issue_state?(blocker_state, terminal_states)

        _ ->
          true
      end)
  end

  defp todo_issue_blocked_by_non_terminal?(_issue, _terminal_states), do: false

  defp terminal_issue_state?(state_name, terminal_states) when is_binary(state_name) do
    MapSet.member?(terminal_states, normalize_issue_state(state_name))
  end

  defp terminal_issue_state?(_state_name, _terminal_states), do: false

  defp active_issue_state?(state_name, active_states) when is_binary(state_name) do
    MapSet.member?(active_states, normalize_issue_state(state_name))
  end

  defp normalize_issue_state(state_name) when is_binary(state_name) do
    String.downcase(String.trim(state_name))
  end

  defp terminal_state_set do
    terminal_state_set(nil)
  end

  defp terminal_state_set(config) do
    settings = config || Config.settings!()

    settings.tracker.terminal_states
    |> Enum.map(&normalize_issue_state/1)
    |> Enum.filter(&(&1 != ""))
    |> MapSet.new()
  end

  defp active_state_set do
    active_state_set(nil)
  end

  defp active_state_set(config) do
    settings = config || Config.settings!()

    settings.tracker.active_states
    |> Enum.map(&normalize_issue_state/1)
    |> Enum.filter(&(&1 != ""))
    |> MapSet.new()
  end

  defp dispatch_issue(%State{} = state, issue, attempt \\ nil, preferred_worker_host \\ nil) do
    case revalidate_issue_for_dispatch(issue, &Tracker.fetch_issue_states_by_ids/1, terminal_state_set(state.config)) do
      {:ok, %Issue{} = refreshed_issue} ->
        do_dispatch_issue(state, refreshed_issue, attempt, preferred_worker_host)

      {:skip, :missing} ->
        Logger.info("Skipping dispatch; issue no longer active or visible: #{issue_context(issue)}")
        state

      {:skip, %Issue{} = refreshed_issue} ->
        Logger.info("Skipping stale dispatch after issue refresh: #{issue_context(refreshed_issue)} state=#{inspect(refreshed_issue.state)} blocked_by=#{length(refreshed_issue.blocked_by)}")

        state

      {:error, reason} ->
        Logger.warning("Skipping dispatch; issue refresh failed for #{issue_context(issue)}: #{inspect(reason)}")
        state
    end
  end

  defp do_dispatch_issue(%State{} = state, issue, attempt, preferred_worker_host) do
    recipient = self()

    case select_worker_host(state, preferred_worker_host) do
      :no_worker_capacity ->
        Logger.debug("No SSH worker slots available for #{issue_context(issue)} preferred_worker_host=#{inspect(preferred_worker_host)}")
        state

      worker_host ->
        spawn_issue_on_worker_host(state, issue, attempt, recipient, worker_host)
    end
  end

  defp spawn_issue_on_worker_host(%State{} = state, issue, attempt, recipient, worker_host) do
    case Task.Supervisor.start_child(SymphonyElixir.TaskSupervisor, fn ->
           AgentRunner.run(issue, recipient, attempt: attempt, worker_host: worker_host)
         end) do
      {:ok, pid} ->
        ref = Process.monitor(pid)

        Logger.info("Dispatching issue to agent: #{issue_context(issue)} pid=#{inspect(pid)} attempt=#{inspect(attempt)} worker_host=#{worker_host || "local"}")

        running =
          Map.put(state.running, issue.id, %{
            pid: pid,
            ref: ref,
            identifier: issue.identifier,
            issue: issue,
            worker_host: worker_host,
            workspace_path: nil,
            runtime_adapter: config_runtime_adapter(state.config),
            phase: runtime_phase_for_issue(issue),
            status: "queued",
            session_id: nil,
            last_codex_message: nil,
            last_codex_timestamp: nil,
            last_codex_event: nil,
            codex_app_server_pid: nil,
            codex_input_tokens: 0,
            codex_output_tokens: 0,
            codex_total_tokens: 0,
            codex_last_reported_input_tokens: 0,
            codex_last_reported_output_tokens: 0,
            codex_last_reported_total_tokens: 0,
            model_id: nil,
            log_path: nil,
            exit_code: nil,
            duration_ms: nil,
            droid_command: nil,
            droid_argv: nil,
            execution_identity: nil,
            branch: nil,
            failure_reason: nil,
            timeout_reason: nil,
            turn_count: 0,
            retry_attempt: normalize_retry_attempt(attempt),
            started_at: DateTime.utc_now()
          })

        %{
          state
          | running: running,
            claimed: MapSet.put(state.claimed, issue.id),
            retry_attempts: Map.delete(state.retry_attempts, issue.id)
        }

      {:error, reason} ->
        Logger.error("Unable to spawn agent for #{issue_context(issue)}: #{inspect(reason)}")
        next_attempt = if is_integer(attempt), do: attempt + 1, else: nil

        schedule_issue_retry(state, issue.id, next_attempt, %{
          identifier: issue.identifier,
          error: "failed to spawn agent: #{inspect(reason)}",
          worker_host: worker_host,
          runtime_adapter: config_runtime_adapter(state.config),
          phase: runtime_phase_for_issue(issue),
          routing: issue_routing_payload(issue, state.config),
          failure_reason: "failed to spawn agent: #{inspect(reason)}",
          timeout_reason: nil
        })
    end
  end

  defp revalidate_issue_for_dispatch(%Issue{id: issue_id}, issue_fetcher, terminal_states)
       when is_binary(issue_id) and is_function(issue_fetcher, 1) do
    case issue_fetcher.([issue_id]) do
      {:ok, [%Issue{} = refreshed_issue | _]} ->
        if retry_candidate_issue?(refreshed_issue, terminal_states) do
          {:ok, refreshed_issue}
        else
          {:skip, refreshed_issue}
        end

      {:ok, []} ->
        {:skip, :missing}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp revalidate_issue_for_dispatch(issue, _issue_fetcher, _terminal_states), do: {:ok, issue}

  defp complete_issue(%State{} = state, issue_id) do
    %{
      state
      | completed: MapSet.put(state.completed, issue_id),
        retry_attempts: Map.delete(state.retry_attempts, issue_id)
    }
  end

  defp schedule_issue_retry(%State{} = state, issue_id, attempt, metadata)
       when is_binary(issue_id) and is_map(metadata) do
    previous_retry = Map.get(state.retry_attempts, issue_id, %{attempt: 0})
    next_attempt = if is_integer(attempt), do: attempt, else: previous_retry.attempt + 1
    delay_ms = retry_delay(next_attempt, metadata, state.config)
    old_timer = Map.get(previous_retry, :timer_ref)
    retry_token = make_ref()
    due_at_ms = System.monotonic_time(:millisecond) + delay_ms
    identifier = pick_retry_identifier(issue_id, previous_retry, metadata)
    error = pick_retry_error(previous_retry, metadata)
    worker_host = pick_retry_worker_host(previous_retry, metadata)
    workspace_path = pick_retry_workspace_path(previous_retry, metadata)
    runtime_adapter = pick_retry_runtime_adapter(previous_retry, metadata, state.config)
    model_id = pick_retry_metadata(previous_retry, metadata, :model_id)
    log_path = pick_retry_metadata(previous_retry, metadata, :log_path)
    exit_code = pick_retry_metadata(previous_retry, metadata, :exit_code)
    duration_ms = pick_retry_metadata(previous_retry, metadata, :duration_ms)
    session_id = pick_retry_metadata(previous_retry, metadata, :session_id)
    droid_command = pick_retry_metadata(previous_retry, metadata, :droid_command)
    droid_argv = pick_retry_metadata(previous_retry, metadata, :droid_argv)
    execution_identity = pick_retry_metadata(previous_retry, metadata, :execution_identity)
    branch = pick_retry_metadata(previous_retry, metadata, :branch)
    phase = pick_retry_metadata(previous_retry, metadata, :phase)
    routing = pick_retry_metadata(previous_retry, metadata, :routing)
    timeout_reason = pick_retry_metadata(previous_retry, metadata, :timeout_reason)
    failure_reason = pick_retry_failure_reason(previous_retry, metadata, timeout_reason)
    status = retry_status_from_reason(error, failure_reason, timeout_reason)

    if is_reference(old_timer) do
      Process.cancel_timer(old_timer)
    end

    timer_ref = Process.send_after(self(), {:retry_issue, issue_id, retry_token}, delay_ms)

    error_suffix = if is_binary(error), do: " error=#{error}", else: ""

    Logger.warning("Retrying issue_id=#{issue_id} issue_identifier=#{identifier} in #{delay_ms}ms (attempt #{next_attempt})#{error_suffix}")

    %{
      state
      | retry_attempts:
          Map.put(state.retry_attempts, issue_id, %{
            attempt: next_attempt,
            timer_ref: timer_ref,
            retry_token: retry_token,
            due_at_ms: due_at_ms,
            identifier: identifier,
            error: error,
            worker_host: worker_host,
            workspace_path: workspace_path,
            runtime_adapter: runtime_adapter,
            model_id: model_id,
            log_path: log_path,
            exit_code: exit_code,
            duration_ms: duration_ms,
            session_id: session_id,
            droid_command: droid_command,
            droid_argv: droid_argv,
            execution_identity: execution_identity,
            branch: branch,
            phase: phase,
            routing: routing,
            failure_reason: failure_reason,
            timeout_reason: timeout_reason,
            status: status
          })
    }
  end

  defp pop_retry_attempt_state(%State{} = state, issue_id, retry_token) when is_reference(retry_token) do
    case Map.get(state.retry_attempts, issue_id) do
      %{attempt: attempt, retry_token: ^retry_token} = retry_entry ->
        metadata = %{
          identifier: Map.get(retry_entry, :identifier),
          error: Map.get(retry_entry, :error),
          worker_host: Map.get(retry_entry, :worker_host),
          workspace_path: Map.get(retry_entry, :workspace_path),
          runtime_adapter: Map.get(retry_entry, :runtime_adapter),
          model_id: Map.get(retry_entry, :model_id),
          log_path: Map.get(retry_entry, :log_path),
          exit_code: Map.get(retry_entry, :exit_code),
          duration_ms: Map.get(retry_entry, :duration_ms),
          session_id: Map.get(retry_entry, :session_id),
          droid_command: Map.get(retry_entry, :droid_command),
          droid_argv: Map.get(retry_entry, :droid_argv),
          execution_identity: Map.get(retry_entry, :execution_identity),
          branch: Map.get(retry_entry, :branch),
          phase: Map.get(retry_entry, :phase),
          routing: Map.get(retry_entry, :routing),
          failure_reason: Map.get(retry_entry, :failure_reason),
          timeout_reason: Map.get(retry_entry, :timeout_reason),
          status: Map.get(retry_entry, :status)
        }

        {:ok, attempt, metadata, %{state | retry_attempts: Map.delete(state.retry_attempts, issue_id)}}

      _ ->
        :missing
    end
  end

  defp handle_retry_issue(%State{} = state, issue_id, attempt, metadata) do
    if configuration_error?(state) do
      Logger.warning(
        "Skipping retry dispatch for issue_id=#{issue_id} issue_identifier=#{metadata[:identifier] || issue_id}; workflow configuration is invalid: #{Config.format_config_error(state.configuration_error)}"
      )

      {:noreply,
       schedule_issue_retry(
         record_poll_error(state, state.configuration_error),
         issue_id,
         attempt + 1,
         Map.merge(metadata, configuration_error_retry_metadata(state.configuration_error))
       )}
    else
      do_handle_retry_issue(state, issue_id, attempt, metadata)
    end
  end

  defp do_handle_retry_issue(%State{} = state, issue_id, attempt, metadata) do
    case Tracker.fetch_candidate_issues() do
      {:ok, issues} ->
        issues
        |> find_issue_by_id(issue_id)
        |> handle_retry_issue_lookup(state, issue_id, attempt, metadata)

      {:error, reason} ->
        Logger.warning("Retry poll failed for issue_id=#{issue_id} issue_identifier=#{metadata[:identifier] || issue_id}: #{inspect(reason)}")

        {:noreply,
         schedule_issue_retry(
           state,
           issue_id,
           attempt + 1,
           Map.merge(metadata, %{error: "retry poll failed: #{inspect(reason)}"})
         )}
    end
  end

  defp handle_retry_issue_lookup(%Issue{} = issue, state, issue_id, attempt, metadata) do
    terminal_states = terminal_state_set(state.config)

    cond do
      terminal_issue_state?(issue.state, terminal_states) ->
        Logger.info("Issue state is terminal: issue_id=#{issue_id} issue_identifier=#{issue.identifier} state=#{issue.state}; removing associated workspace")

        cleanup_issue_workspace(issue.identifier, metadata[:worker_host])
        {:noreply, release_issue_claim(state, issue_id)}

      retry_candidate_issue?(issue, terminal_states) ->
        handle_active_retry(state, issue, attempt, metadata)

      true ->
        Logger.debug("Issue left active states, removing claim issue_id=#{issue_id} issue_identifier=#{issue.identifier}")

        {:noreply, release_issue_claim(state, issue_id)}
    end
  end

  defp handle_retry_issue_lookup(nil, state, issue_id, _attempt, _metadata) do
    Logger.debug("Issue no longer visible, removing claim issue_id=#{issue_id}")
    {:noreply, release_issue_claim(state, issue_id)}
  end

  defp cleanup_issue_workspace(identifier, worker_host \\ nil)

  defp cleanup_issue_workspace(identifier, worker_host) when is_binary(identifier) do
    Workspace.remove_issue_workspaces(identifier, worker_host)
  end

  defp cleanup_issue_workspace(_identifier, _worker_host), do: :ok

  defp run_terminal_workspace_cleanup(nil), do: :ok

  defp run_terminal_workspace_cleanup(config) do
    case Tracker.fetch_issues_by_states(config.tracker.terminal_states) do
      {:ok, issues} ->
        issues
        |> Enum.each(fn
          %Issue{identifier: identifier} when is_binary(identifier) ->
            cleanup_issue_workspace(identifier)

          _ ->
            :ok
        end)

      {:error, reason} ->
        Logger.warning("Skipping startup terminal workspace cleanup; failed to fetch terminal issues: #{inspect(reason)}")
    end
  end

  defp notify_dashboard do
    StatusDashboard.notify_update()
  end

  defp handle_active_retry(state, issue, attempt, metadata) do
    if retry_candidate_issue?(issue, terminal_state_set(state.config)) and
         dispatch_slots_available?(issue, state) and
         worker_slots_available?(state, metadata[:worker_host]) do
      {:noreply, dispatch_issue(state, issue, attempt, metadata[:worker_host])}
    else
      Logger.debug("No available slots for retrying #{issue_context(issue)}; retrying again")

      {:noreply,
       schedule_issue_retry(
         state,
         issue.id,
         attempt + 1,
         Map.merge(metadata, %{
           identifier: issue.identifier,
           error: "no available orchestrator slots"
         })
       )}
    end
  end

  defp release_issue_claim(%State{} = state, issue_id) do
    %{state | claimed: MapSet.delete(state.claimed, issue_id)}
  end

  defp retry_delay(attempt, metadata, config)
       when is_integer(attempt) and attempt > 0 and is_map(metadata) do
    if metadata[:delay_type] == :continuation and attempt == 1 do
      @continuation_retry_delay_ms
    else
      failure_retry_delay(attempt, config)
    end
  end

  defp failure_retry_delay(attempt, config) do
    max_delay_power = min(attempt - 1, 10)
    min(@failure_retry_base_ms * (1 <<< max_delay_power), config_max_retry_backoff_ms(config))
  end

  defp normalize_retry_attempt(attempt) when is_integer(attempt) and attempt > 0, do: attempt
  defp normalize_retry_attempt(_attempt), do: 0

  defp next_retry_attempt_from_running(running_entry) do
    case Map.get(running_entry, :retry_attempt) do
      attempt when is_integer(attempt) and attempt > 0 -> attempt + 1
      _ -> nil
    end
  end

  defp retry_metadata_from_running(running_entry, overrides, config) do
    Map.merge(
      %{
        identifier: running_entry.identifier,
        worker_host: Map.get(running_entry, :worker_host),
        workspace_path: Map.get(running_entry, :workspace_path),
        runtime_adapter: Map.get(running_entry, :runtime_adapter),
        model_id: Map.get(running_entry, :model_id),
        log_path: Map.get(running_entry, :log_path),
        exit_code: Map.get(running_entry, :exit_code),
        duration_ms: Map.get(running_entry, :duration_ms),
        session_id: Map.get(running_entry, :session_id),
        droid_command: Map.get(running_entry, :droid_command),
        droid_argv: Map.get(running_entry, :droid_argv),
        execution_identity: Map.get(running_entry, :execution_identity),
        branch: Map.get(running_entry, :branch),
        phase: Map.get(running_entry, :phase) || runtime_phase_for_issue(Map.get(running_entry, :issue)),
        routing: Map.get(running_entry, :routing) || issue_routing_payload(Map.get(running_entry, :issue), config),
        failure_reason: Map.get(running_entry, :failure_reason),
        timeout_reason: Map.get(running_entry, :timeout_reason)
      },
      overrides
    )
  end

  defp pick_retry_identifier(issue_id, previous_retry, metadata) do
    metadata[:identifier] || Map.get(previous_retry, :identifier) || issue_id
  end

  defp pick_retry_error(previous_retry, metadata) do
    metadata[:error] || Map.get(previous_retry, :error)
  end

  defp pick_retry_worker_host(previous_retry, metadata) do
    metadata[:worker_host] || Map.get(previous_retry, :worker_host)
  end

  defp pick_retry_workspace_path(previous_retry, metadata) do
    metadata[:workspace_path] || Map.get(previous_retry, :workspace_path)
  end

  defp pick_retry_runtime_adapter(previous_retry, metadata, config) do
    metadata[:runtime_adapter] || Map.get(previous_retry, :runtime_adapter) || config_runtime_adapter(config)
  end

  defp pick_retry_metadata(previous_retry, metadata, key) do
    metadata[key] || Map.get(previous_retry, key)
  end

  defp pick_retry_failure_reason(previous_retry, metadata, timeout_reason) do
    cond do
      present_string?(metadata[:failure_reason]) ->
        metadata[:failure_reason]

      present_string?(timeout_reason) ->
        nil

      Map.has_key?(metadata, :failure_reason) ->
        metadata[:failure_reason]

      true ->
        Map.get(previous_retry, :failure_reason)
    end
  end

  defp retry_failure_reason_from_running(running_entry, fallback_error) do
    cond do
      present_string?(Map.get(running_entry, :failure_reason)) ->
        Map.get(running_entry, :failure_reason)

      present_string?(Map.get(running_entry, :timeout_reason)) ->
        nil

      true ->
        fallback_error
    end
  end

  defp retry_status_from_reason(error, failure_reason, timeout_reason) do
    if present_string?(timeout_reason) or timeout_error?(error) do
      "timed_out"
    else
      retry_failure_status(error, failure_reason)
    end
  end

  defp retry_failure_status(error, _failure_reason) when is_binary(error), do: "failed"
  defp retry_failure_status(_error, failure_reason) when is_binary(failure_reason), do: "failed"
  defp retry_failure_status(_error, _failure_reason), do: "queued"

  defp timeout_error?(error) when is_binary(error) do
    normalized = String.downcase(error)

    String.contains?(normalized, "timeout") or String.contains?(normalized, "timed out") or
      String.contains?(normalized, "stalled")
  end

  defp timeout_error?(_error), do: false

  defp maybe_put_runtime_value(running_entry, _key, nil), do: running_entry

  defp maybe_put_runtime_value(running_entry, key, value) when is_map(running_entry) do
    Map.put(running_entry, key, value)
  end

  defp select_worker_host(%State{} = state, preferred_worker_host) do
    case config_worker_ssh_hosts(state.config) do
      [] ->
        nil

      hosts ->
        available_hosts = Enum.filter(hosts, &worker_host_slots_available?(state, &1))

        cond do
          available_hosts == [] ->
            :no_worker_capacity

          preferred_worker_host_available?(preferred_worker_host, available_hosts) ->
            preferred_worker_host

          true ->
            least_loaded_worker_host(state, available_hosts)
        end
    end
  end

  defp preferred_worker_host_available?(preferred_worker_host, hosts)
       when is_binary(preferred_worker_host) and is_list(hosts) do
    preferred_worker_host != "" and preferred_worker_host in hosts
  end

  defp preferred_worker_host_available?(_preferred_worker_host, _hosts), do: false

  defp least_loaded_worker_host(%State{} = state, hosts) when is_list(hosts) do
    hosts
    |> Enum.with_index()
    |> Enum.min_by(fn {host, index} ->
      {running_worker_host_count(state.running, host), index}
    end)
    |> elem(0)
  end

  defp running_worker_host_count(running, worker_host) when is_map(running) and is_binary(worker_host) do
    Enum.count(running, fn
      {_issue_id, %{worker_host: ^worker_host}} -> true
      _ -> false
    end)
  end

  defp worker_slots_available?(%State{} = state) do
    select_worker_host(state, nil) != :no_worker_capacity
  end

  defp worker_slots_available?(%State{} = state, preferred_worker_host) do
    select_worker_host(state, preferred_worker_host) != :no_worker_capacity
  end

  defp worker_host_slots_available?(%State{} = state, worker_host) when is_binary(worker_host) do
    case config_worker_max_concurrent_agents_per_host(state.config) do
      limit when is_integer(limit) and limit > 0 ->
        running_worker_host_count(state.running, worker_host) < limit

      _ ->
        true
    end
  end

  defp find_issue_by_id(issues, issue_id) when is_binary(issue_id) do
    Enum.find(issues, fn
      %Issue{id: ^issue_id} ->
        true

      _ ->
        false
    end)
  end

  defp find_issue_id_for_ref(running, ref) do
    running
    |> Enum.find_value(fn {issue_id, %{ref: running_ref}} ->
      if running_ref == ref, do: issue_id
    end)
  end

  defp running_entry_session_id(%{session_id: session_id}) when is_binary(session_id),
    do: session_id

  defp running_entry_session_id(_running_entry), do: "n/a"

  defp issue_context(%Issue{id: issue_id, identifier: identifier}) do
    "issue_id=#{issue_id} issue_identifier=#{identifier}"
  end

  defp available_slots(%State{} = state) do
    max(
      (state.max_concurrent_agents || config_max_concurrent_agents(state.config)) -
        map_size(state.running),
      0
    )
  end

  @spec request_refresh() :: map() | :unavailable
  def request_refresh do
    request_refresh(__MODULE__)
  end

  @spec request_refresh(GenServer.server()) :: map() | :unavailable
  def request_refresh(server) do
    if Process.whereis(server) do
      GenServer.call(server, :request_refresh)
    else
      :unavailable
    end
  end

  @spec snapshot() :: map() | :timeout | :unavailable
  def snapshot, do: snapshot(__MODULE__, 15_000)

  @spec snapshot(GenServer.server(), timeout()) :: map() | :timeout | :unavailable
  def snapshot(server, timeout) do
    if Process.whereis(server) do
      try do
        GenServer.call(server, :snapshot, timeout)
      catch
        :exit, {:timeout, _} -> :timeout
        :exit, _ -> :unavailable
      end
    else
      :unavailable
    end
  end

  @impl true
  def handle_call(:snapshot, _from, state) do
    state = refresh_runtime_config(state)
    config = state.config
    now = DateTime.utc_now()
    now_ms = System.monotonic_time(:millisecond)

    running =
      state.running
      |> Enum.map(fn {issue_id, metadata} ->
        %{
          issue_id: issue_id,
          identifier: metadata.identifier,
          state: metadata.issue.state,
          runtime_adapter: Map.get(metadata, :runtime_adapter) || config_runtime_adapter(config),
          phase: Map.get(metadata, :phase) || runtime_phase_for_issue(Map.get(metadata, :issue)),
          status: Map.get(metadata, :status),
          worker_host: Map.get(metadata, :worker_host),
          workspace_path: Map.get(metadata, :workspace_path),
          session_id: metadata.session_id,
          codex_app_server_pid: metadata.codex_app_server_pid,
          codex_input_tokens: metadata.codex_input_tokens,
          codex_output_tokens: metadata.codex_output_tokens,
          codex_total_tokens: metadata.codex_total_tokens,
          turn_count: Map.get(metadata, :turn_count, 0),
          started_at: metadata.started_at,
          last_codex_timestamp: metadata.last_codex_timestamp,
          last_codex_message: metadata.last_codex_message,
          last_codex_event: metadata.last_codex_event,
          model_id: Map.get(metadata, :model_id),
          log_path: Map.get(metadata, :log_path),
          exit_code: Map.get(metadata, :exit_code),
          duration_ms: Map.get(metadata, :duration_ms),
          droid_command: Map.get(metadata, :droid_command),
          droid_argv: Map.get(metadata, :droid_argv),
          execution_identity: Map.get(metadata, :execution_identity),
          branch: Map.get(metadata, :branch),
          failure_reason: Map.get(metadata, :failure_reason),
          timeout_reason: Map.get(metadata, :timeout_reason),
          routing: issue_routing_payload(metadata.issue, config),
          runtime_seconds: running_seconds(metadata.started_at, now)
        }
      end)

    retrying =
      state.retry_attempts
      |> Enum.map(fn {issue_id, %{attempt: attempt, due_at_ms: due_at_ms} = retry} ->
        %{
          issue_id: issue_id,
          attempt: attempt,
          due_in_ms: max(0, due_at_ms - now_ms),
          identifier: Map.get(retry, :identifier),
          error: Map.get(retry, :error),
          runtime_adapter: Map.get(retry, :runtime_adapter) || config_runtime_adapter(config),
          worker_host: Map.get(retry, :worker_host),
          workspace_path: Map.get(retry, :workspace_path),
          model_id: Map.get(retry, :model_id),
          log_path: Map.get(retry, :log_path),
          exit_code: Map.get(retry, :exit_code),
          duration_ms: Map.get(retry, :duration_ms),
          session_id: Map.get(retry, :session_id),
          droid_command: Map.get(retry, :droid_command),
          droid_argv: Map.get(retry, :droid_argv),
          execution_identity: Map.get(retry, :execution_identity),
          branch: Map.get(retry, :branch),
          phase: Map.get(retry, :phase),
          status: Map.get(retry, :status),
          routing: Map.get(retry, :routing),
          failure_reason: Map.get(retry, :failure_reason),
          timeout_reason: Map.get(retry, :timeout_reason)
        }
      end)

    {:reply,
     %{
       running: running,
       retrying: retrying,
       codex_totals: state.codex_totals,
       rate_limits: Map.get(state, :codex_rate_limits),
       polling: polling_snapshot(state, now_ms, config),
       runtime: runtime_identity_snapshot(config, state)
     }, state}
  end

  def handle_call(:request_refresh, _from, state) do
    now_ms = System.monotonic_time(:millisecond)
    already_due? = is_integer(state.next_poll_due_at_ms) and state.next_poll_due_at_ms <= now_ms
    coalesced = state.poll_check_in_progress == true or already_due?
    state = if coalesced, do: state, else: schedule_tick(state, 0)

    {:reply,
     %{
       queued: true,
       coalesced: coalesced,
       requested_at: DateTime.utc_now(),
       operations: ["poll", "reconcile"]
     }, state}
  end

  defp polling_snapshot(%State{} = state, now_ms, config) do
    %{
      enabled?: true,
      checking?: state.poll_check_in_progress == true,
      next_poll_in_ms: next_poll_in_ms(state.next_poll_due_at_ms, now_ms),
      poll_interval_ms: state.poll_interval_ms,
      last_success_at: state.last_poll_success_at,
      last_error: poll_error_payload(state.last_poll_error, state.last_poll_error_at),
      manual_refresh: %{method: "POST", path: "/api/v1/refresh"},
      routing: routing_snapshot(config)
    }
  end

  defp routing_snapshot(config) do
    if is_nil(config) do
      nil
    else
      %{
        tracker: config.tracker.kind,
        mode: config.tracker.routing,
        source: routing_source(config),
        scope: routing_scope(config),
        active_states: config.tracker.active_states,
        terminal_states: config.tracker.terminal_states
      }
      |> maybe_put_issue_identifier_constraint(config.tracker.include_issue_identifiers)
    end
  end

  defp maybe_put_issue_identifier_constraint(routing, include_issue_identifiers) do
    if IssueFilter.constrained?(include_issue_identifiers) do
      routing
      |> Map.put(:constrained, true)
      |> Map.put(:include_issue_identifiers, include_issue_identifiers)
    else
      routing
    end
  end

  defp routing_scope(config) do
    cond do
      present_string?(config.tracker.team_key) ->
        %{kind: :team_key, key: String.trim(config.tracker.team_key)}

      present_string?(config.tracker.project_slug) ->
        %{kind: :project_slug, key: String.trim(config.tracker.project_slug)}

      true ->
        nil
    end
  end

  defp routing_source(config) do
    "#{config.tracker.kind}_#{config.tracker.routing}_polling"
  end

  defp issue_routing_payload(%Issue{} = issue, config) do
    if is_nil(config) do
      nil
    else
      %{
        mode: config.tracker.routing,
        source: routing_source(config),
        assigned_to_worker: issue.assigned_to_worker,
        assignee_id: issue.assignee_id,
        delegate_id: issue.delegate_id
      }
    end
  end

  defp issue_routing_payload(_issue, _config), do: nil

  defp runtime_phase_for_issue(%Issue{state: state}) when is_binary(state) do
    normalized =
      state
      |> String.downcase()
      |> String.trim()

    Map.get(@phase_by_state, normalized) || fallback_runtime_phase(normalized)
  end

  defp runtime_phase_for_issue(_issue), do: "runtime"

  defp fallback_runtime_phase(""), do: "runtime"

  defp fallback_runtime_phase(state) do
    state
    |> String.replace(~r/[^a-z0-9]+/, "_")
    |> String.trim("_")
  end

  defp poll_error_payload(nil, _last_poll_error_at), do: nil

  defp poll_error_payload(reason, last_poll_error_at) do
    %{
      at: last_poll_error_at,
      type: poll_error_type(reason),
      message: inspect(reason)
    }
  end

  defp poll_error_type({:linear_api_status, 429}), do: :linear_rate_limit
  defp poll_error_type({:linear_api_status, _status}), do: :linear_api_error
  defp poll_error_type({:linear_graphql_errors, _errors}), do: :linear_graphql_error
  defp poll_error_type({:linear_api_request, _reason}), do: :linear_api_error
  defp poll_error_type(:missing_linear_api_token), do: :configuration_error
  defp poll_error_type(:missing_linear_issue_scope), do: :configuration_error
  defp poll_error_type(:missing_tracker_kind), do: :configuration_error
  defp poll_error_type(:missing_runtime_adapter), do: :configuration_error
  defp poll_error_type(:missing_valid_workflow_config), do: :configuration_error
  defp poll_error_type({:unsupported_tracker_kind, _kind}), do: :configuration_error
  defp poll_error_type({:unsupported_runtime_adapter, _adapter}), do: :configuration_error
  defp poll_error_type({:invalid_workflow_config, _message}), do: :configuration_error
  defp poll_error_type({:missing_workflow_file, _path, _reason}), do: :configuration_error
  defp poll_error_type(:workflow_front_matter_not_a_map), do: :configuration_error
  defp poll_error_type({:workflow_parse_error, _reason}), do: :configuration_error
  defp poll_error_type(_reason), do: :linear_error

  defp runtime_identity_snapshot(config, %State{} = state) do
    cwd = File.cwd!()

    %{
      service_cwd: cwd,
      workflow_path: Workflow.workflow_file_path(),
      runtime_adapter: config_runtime_adapter(config),
      codex_command: config_codex_command(config),
      droid_command: config_droid_command(config),
      droid_model: config_droid_model(config),
      droid_auto: config_droid_auto(config),
      worker_ssh_hosts: runtime_identity_worker_ssh_hosts(config),
      configuration_error: configuration_error_payload(state),
      branch: git_metadata(cwd, ["branch", "--show-current"]),
      commit: git_metadata(cwd, ["rev-parse", "HEAD"])
    }
  end

  defp git_metadata(cwd, args) when is_binary(cwd) and is_list(args) do
    case System.cmd("git", ["-C", cwd | args], stderr_to_stdout: true) do
      {output, 0} ->
        output
        |> String.trim()
        |> blank_to_nil()

      _ ->
        nil
    end
  rescue
    _error -> nil
  end

  defp blank_to_nil(""), do: nil
  defp blank_to_nil(value), do: value

  defp config_poll_interval_ms(nil), do: @default_poll_interval_ms
  defp config_poll_interval_ms(config), do: config.polling.interval_ms

  defp config_max_concurrent_agents(nil), do: @default_max_concurrent_agents
  defp config_max_concurrent_agents(config), do: config.agent.max_concurrent_agents

  defp config_max_concurrent_agents_for_state(nil, state_name),
    do: Config.max_concurrent_agents_for_state(state_name)

  defp config_max_concurrent_agents_for_state(config, state_name) when is_binary(state_name) do
    Map.get(
      config.agent.max_concurrent_agents_by_state,
      Schema.normalize_issue_state(state_name),
      config.agent.max_concurrent_agents
    )
  end

  defp config_max_concurrent_agents_for_state(config, _state_name), do: config_max_concurrent_agents(config)

  defp config_max_retry_backoff_ms(nil), do: @default_max_retry_backoff_ms
  defp config_max_retry_backoff_ms(config), do: config.agent.max_retry_backoff_ms

  defp config_runtime_stall_timeout_ms(nil), do: 0

  defp config_runtime_stall_timeout_ms(config) do
    case config.runtime.adapter do
      "droid" -> config.droid.stall_timeout_ms
      _ -> config.codex.stall_timeout_ms
    end
  end

  defp config_runtime_adapter(nil), do: nil
  defp config_runtime_adapter(config), do: config.runtime.adapter

  defp config_codex_command(nil), do: nil
  defp config_codex_command(config), do: config.codex.command

  defp config_droid_command(nil), do: nil
  defp config_droid_command(config), do: config.droid.command

  defp config_droid_model(nil), do: nil
  defp config_droid_model(config), do: config.droid.model

  defp config_droid_auto(nil), do: nil
  defp config_droid_auto(config), do: config.droid.auto

  defp runtime_identity_worker_ssh_hosts(nil), do: []
  defp runtime_identity_worker_ssh_hosts(config), do: config_worker_ssh_hosts(config)

  defp config_worker_ssh_hosts(nil), do: Config.settings!().worker.ssh_hosts
  defp config_worker_ssh_hosts(config), do: config.worker.ssh_hosts

  defp config_worker_max_concurrent_agents_per_host(nil), do: Config.settings!().worker.max_concurrent_agents_per_host
  defp config_worker_max_concurrent_agents_per_host(config), do: config.worker.max_concurrent_agents_per_host

  defp present_string?(value) when is_binary(value), do: String.trim(value) != ""
  defp present_string?(_value), do: false

  defp integrate_codex_update(running_entry, %{event: event, timestamp: timestamp} = update) do
    token_delta = extract_token_delta(running_entry, update)
    codex_input_tokens = Map.get(running_entry, :codex_input_tokens, 0)
    codex_output_tokens = Map.get(running_entry, :codex_output_tokens, 0)
    codex_total_tokens = Map.get(running_entry, :codex_total_tokens, 0)
    codex_app_server_pid = Map.get(running_entry, :codex_app_server_pid)
    last_reported_input = Map.get(running_entry, :codex_last_reported_input_tokens, 0)
    last_reported_output = Map.get(running_entry, :codex_last_reported_output_tokens, 0)
    last_reported_total = Map.get(running_entry, :codex_last_reported_total_tokens, 0)
    turn_count = Map.get(running_entry, :turn_count, 0)
    runtime_metadata = extract_runtime_metadata(update)

    {
      Map.merge(running_entry, %{
        last_codex_timestamp: timestamp,
        last_codex_message: summarize_codex_update(update),
        session_id: session_id_for_update(running_entry.session_id, update),
        runtime_adapter: runtime_adapter_for_update(Map.get(running_entry, :runtime_adapter), update),
        last_codex_event: event,
        codex_app_server_pid: codex_app_server_pid_for_update(codex_app_server_pid, update),
        codex_input_tokens: codex_input_tokens + token_delta.input_tokens,
        codex_output_tokens: codex_output_tokens + token_delta.output_tokens,
        codex_total_tokens: codex_total_tokens + token_delta.total_tokens,
        codex_last_reported_input_tokens: max(last_reported_input, token_delta.input_reported),
        codex_last_reported_output_tokens: max(last_reported_output, token_delta.output_reported),
        codex_last_reported_total_tokens: max(last_reported_total, token_delta.total_reported),
        model_id: runtime_metadata_value(running_entry, runtime_metadata, :model_id),
        log_path: runtime_metadata_value(running_entry, runtime_metadata, :log_path),
        exit_code: runtime_metadata_value(running_entry, runtime_metadata, :exit_code),
        duration_ms: runtime_metadata_value(running_entry, runtime_metadata, :duration_ms),
        droid_command: runtime_metadata_value(running_entry, runtime_metadata, :droid_command),
        droid_argv: runtime_metadata_value(running_entry, runtime_metadata, :droid_argv),
        execution_identity: runtime_metadata_value(running_entry, runtime_metadata, :execution_identity),
        branch: runtime_metadata_value(running_entry, runtime_metadata, :branch),
        phase: runtime_metadata_value(running_entry, runtime_metadata, :phase),
        status: runtime_metadata_value(running_entry, runtime_metadata, :status),
        failure_reason: runtime_metadata_value(running_entry, runtime_metadata, :failure_reason),
        timeout_reason: runtime_metadata_value(running_entry, runtime_metadata, :timeout_reason),
        planning_spec_complete: runtime_metadata_value(running_entry, runtime_metadata, :planning_spec_complete),
        turn_count: turn_count_for_update(turn_count, running_entry.session_id, update)
      }),
      token_delta
    }
  end

  defp codex_app_server_pid_for_update(_existing, %{codex_app_server_pid: pid})
       when is_binary(pid),
       do: pid

  defp codex_app_server_pid_for_update(_existing, %{codex_app_server_pid: pid})
       when is_integer(pid),
       do: Integer.to_string(pid)

  defp codex_app_server_pid_for_update(_existing, %{codex_app_server_pid: pid}) when is_list(pid),
    do: to_string(pid)

  defp codex_app_server_pid_for_update(existing, _update), do: existing

  defp session_id_for_update(_existing, %{session_id: session_id}) when is_binary(session_id),
    do: session_id

  defp session_id_for_update(existing, _update), do: existing

  defp runtime_adapter_for_update(_existing, %{runtime_adapter: runtime_adapter})
       when is_binary(runtime_adapter),
       do: runtime_adapter

  defp runtime_adapter_for_update(existing, _update), do: existing

  defp turn_count_for_update(existing_count, existing_session_id, %{
         event: :session_started,
         session_id: session_id
       })
       when is_integer(existing_count) and is_binary(session_id) do
    if session_id == existing_session_id do
      existing_count
    else
      existing_count + 1
    end
  end

  defp turn_count_for_update(existing_count, _existing_session_id, _update)
       when is_integer(existing_count),
       do: existing_count

  defp turn_count_for_update(_existing_count, _existing_session_id, _update), do: 0

  defp summarize_codex_update(update) do
    %{
      event: update[:event],
      message: update[:payload] || update[:raw],
      timestamp: update[:timestamp]
    }
  end

  defp extract_runtime_metadata(update) when is_map(update) do
    %{
      model_id: metadata_value(update, [:model_id, "model_id", :model, "model"]),
      log_path: metadata_value(update, [:log_path, "log_path"]),
      exit_code: metadata_value(update, [:exit_code, "exit_code"]),
      duration_ms: metadata_value(update, [:duration_ms, "duration_ms"]),
      droid_command: metadata_value(update, [:droid_command, "droid_command"]),
      droid_argv: metadata_value(update, [:droid_argv, "droid_argv"]),
      execution_identity: metadata_value(update, [:execution_identity, "execution_identity"]),
      branch: metadata_value(update, [:branch, "branch"]),
      phase: metadata_value(update, [:phase, "phase"]),
      status: runtime_status_for_update(update),
      failure_reason: failure_reason_for_update(update),
      timeout_reason: timeout_reason_for_update(update),
      planning_spec_complete: metadata_value(update, [:planning_spec_complete, "planning_spec_complete"])
    }
  end

  defp runtime_metadata_value(running_entry, runtime_metadata, key) do
    case Map.get(runtime_metadata, key) do
      nil -> Map.get(running_entry, key)
      value -> value
    end
  end

  defp metadata_value(update, keys) when is_map(update) and is_list(keys) do
    Enum.find_value(keys, fn key ->
      case Map.get(update, key) do
        nil -> nil
        value -> value
      end
    end)
  end

  defp runtime_status_for_update(update) when is_map(update) do
    metadata_value(update, [:status, "status"])
    |> present_string_or(fn ->
      case Map.get(update, :event) || Map.get(update, "event") do
        event when event in [:turn_timed_out, "turn_timed_out"] -> "timed_out"
        event when event in [:session_started, "session_started", :notification, "notification"] -> "running"
        event when event in [:turn_completed, "turn_completed"] -> "completed"
        event when event in [:turn_failed, "turn_failed", :malformed, "malformed", :startup_failed, "startup_failed"] -> "failed"
        event when event in [:turn_ended_with_error, "turn_ended_with_error", :turn_cancelled, "turn_cancelled"] -> "failed"
        _ -> nil
      end
    end)
  end

  defp failure_reason_for_update(update) when is_map(update) do
    metadata_value(update, [:failure_reason, "failure_reason"])
    |> reason_to_string()
    |> present_string_or(fn ->
      case Map.get(update, :event) || Map.get(update, "event") do
        event
        when event in [
               :turn_failed,
               "turn_failed",
               :malformed,
               "malformed",
               :startup_failed,
               "startup_failed",
               :turn_ended_with_error,
               "turn_ended_with_error",
               :turn_cancelled,
               "turn_cancelled"
             ] ->
          update
          |> metadata_value([:reason, "reason"])
          |> reason_to_string()

        _ ->
          nil
      end
    end)
  end

  defp timeout_reason_for_update(update) when is_map(update) do
    metadata_value(update, [:timeout_reason, "timeout_reason"])
    |> reason_to_string()
    |> present_string_or(fn ->
      case Map.get(update, :event) || Map.get(update, "event") do
        event when event in [:turn_timed_out, "turn_timed_out"] ->
          update
          |> metadata_value([:reason, "reason"])
          |> reason_to_string()

        _ ->
          nil
      end
    end)
  end

  defp present_string_or(value, fallback) when is_function(fallback, 0) do
    if present_string?(value), do: value, else: fallback.()
  end

  defp reason_to_string(nil), do: nil
  defp reason_to_string(reason) when is_binary(reason), do: reason
  defp reason_to_string(reason), do: inspect(reason)

  defp schedule_tick(%State{} = state, delay_ms) when is_integer(delay_ms) and delay_ms >= 0 do
    if is_reference(state.tick_timer_ref) do
      Process.cancel_timer(state.tick_timer_ref)
    end

    tick_token = make_ref()
    timer_ref = Process.send_after(self(), {:tick, tick_token}, delay_ms)

    %{
      state
      | tick_timer_ref: timer_ref,
        tick_token: tick_token,
        next_poll_due_at_ms: System.monotonic_time(:millisecond) + delay_ms
    }
  end

  defp schedule_poll_cycle_start do
    :timer.send_after(@poll_transition_render_delay_ms, self(), :run_poll_cycle)
    :ok
  end

  defp next_poll_in_ms(nil, _now_ms), do: nil

  defp next_poll_in_ms(next_poll_due_at_ms, now_ms) when is_integer(next_poll_due_at_ms) do
    max(0, next_poll_due_at_ms - now_ms)
  end

  defp pop_running_entry(state, issue_id) do
    {Map.get(state.running, issue_id), %{state | running: Map.delete(state.running, issue_id)}}
  end

  defp record_session_completion_totals(state, running_entry) when is_map(running_entry) do
    runtime_seconds = running_seconds(running_entry.started_at, DateTime.utc_now())

    codex_totals =
      apply_token_delta(
        state.codex_totals,
        %{
          input_tokens: 0,
          output_tokens: 0,
          total_tokens: 0,
          seconds_running: runtime_seconds
        }
      )

    %{state | codex_totals: codex_totals}
  end

  defp record_session_completion_totals(state, _running_entry), do: state

  defp refresh_runtime_config(%State{} = state) do
    case Config.settings() do
      {:ok, config} ->
        %{
          state
          | config: config,
            configuration_error: nil,
            configuration_error_at: nil,
            poll_interval_ms: config_poll_interval_ms(config),
            max_concurrent_agents: config_max_concurrent_agents(config)
        }

      {:error, reason} ->
        %{
          state
          | configuration_error: reason,
            configuration_error_at: configuration_error_at(state, reason)
        }
    end
  end

  defp retry_candidate_issue?(%Issue{} = issue, terminal_states) do
    candidate_issue?(issue, active_state_set(), terminal_states) and
      !todo_issue_blocked_by_non_terminal?(issue, terminal_states)
  end

  defp dispatch_slots_available?(%Issue{} = issue, %State{} = state) do
    available_slots(state) > 0 and state_slots_available?(issue, state)
  end

  defp apply_codex_token_delta(
         %{codex_totals: codex_totals} = state,
         %{input_tokens: input, output_tokens: output, total_tokens: total} = token_delta
       )
       when is_integer(input) and is_integer(output) and is_integer(total) do
    %{state | codex_totals: apply_token_delta(codex_totals, token_delta)}
  end

  defp apply_codex_token_delta(state, _token_delta), do: state

  defp apply_codex_rate_limits(%State{} = state, update) when is_map(update) do
    case extract_rate_limits(update) do
      %{} = rate_limits ->
        %{state | codex_rate_limits: rate_limits}

      _ ->
        state
    end
  end

  defp apply_codex_rate_limits(state, _update), do: state

  defp apply_token_delta(codex_totals, token_delta) do
    input_tokens = Map.get(codex_totals, :input_tokens, 0) + token_delta.input_tokens
    output_tokens = Map.get(codex_totals, :output_tokens, 0) + token_delta.output_tokens
    total_tokens = Map.get(codex_totals, :total_tokens, 0) + token_delta.total_tokens

    seconds_running =
      Map.get(codex_totals, :seconds_running, 0) + Map.get(token_delta, :seconds_running, 0)

    %{
      input_tokens: max(0, input_tokens),
      output_tokens: max(0, output_tokens),
      total_tokens: max(0, total_tokens),
      seconds_running: max(0, seconds_running)
    }
  end

  defp extract_token_delta(running_entry, %{event: _, timestamp: _} = update) do
    running_entry = running_entry || %{}
    usage = extract_token_usage(update)

    {
      compute_token_delta(
        running_entry,
        :input,
        usage,
        :codex_last_reported_input_tokens
      ),
      compute_token_delta(
        running_entry,
        :output,
        usage,
        :codex_last_reported_output_tokens
      ),
      compute_token_delta(
        running_entry,
        :total,
        usage,
        :codex_last_reported_total_tokens
      )
    }
    |> Tuple.to_list()
    |> then(fn [input, output, total] ->
      %{
        input_tokens: input.delta,
        output_tokens: output.delta,
        total_tokens: total.delta,
        input_reported: input.reported,
        output_reported: output.reported,
        total_reported: total.reported
      }
    end)
  end

  defp compute_token_delta(running_entry, token_key, usage, reported_key) do
    next_total = get_token_usage(usage, token_key)
    prev_reported = Map.get(running_entry, reported_key, 0)

    delta =
      if is_integer(next_total) and next_total >= prev_reported do
        next_total - prev_reported
      else
        0
      end

    %{
      delta: max(delta, 0),
      reported: if(is_integer(next_total), do: next_total, else: prev_reported)
    }
  end

  defp extract_token_usage(update) do
    payloads = [
      update[:usage],
      Map.get(update, "usage"),
      Map.get(update, :usage),
      update[:payload],
      Map.get(update, "payload"),
      update
    ]

    Enum.find_value(payloads, &absolute_token_usage_from_payload/1) ||
      Enum.find_value(payloads, &turn_completed_usage_from_payload/1) ||
      %{}
  end

  defp extract_rate_limits(update) do
    rate_limits_from_payload(update[:rate_limits]) ||
      rate_limits_from_payload(Map.get(update, "rate_limits")) ||
      rate_limits_from_payload(Map.get(update, :rate_limits)) ||
      rate_limits_from_payload(update[:payload]) ||
      rate_limits_from_payload(Map.get(update, "payload")) ||
      rate_limits_from_payload(update)
  end

  defp absolute_token_usage_from_payload(payload) when is_map(payload) do
    absolute_paths = [
      ["params", "msg", "payload", "info", "total_token_usage"],
      [:params, :msg, :payload, :info, :total_token_usage],
      ["params", "msg", "info", "total_token_usage"],
      [:params, :msg, :info, :total_token_usage],
      ["params", "tokenUsage", "total"],
      [:params, :tokenUsage, :total],
      ["tokenUsage", "total"],
      [:tokenUsage, :total]
    ]

    explicit_map_at_paths(payload, absolute_paths)
  end

  defp absolute_token_usage_from_payload(_payload), do: nil

  defp turn_completed_usage_from_payload(payload) when is_map(payload) do
    method = Map.get(payload, "method") || Map.get(payload, :method)

    if method in ["turn/completed", :turn_completed] do
      direct =
        Map.get(payload, "usage") ||
          Map.get(payload, :usage) ||
          map_at_path(payload, ["params", "usage"]) ||
          map_at_path(payload, [:params, :usage])

      if is_map(direct) and integer_token_map?(direct), do: direct
    end
  end

  defp turn_completed_usage_from_payload(_payload), do: nil

  defp rate_limits_from_payload(payload) when is_map(payload) do
    direct = Map.get(payload, "rate_limits") || Map.get(payload, :rate_limits)

    cond do
      rate_limits_map?(direct) ->
        direct

      rate_limits_map?(payload) ->
        payload

      true ->
        rate_limit_payloads(payload)
    end
  end

  defp rate_limits_from_payload(payload) when is_list(payload) do
    rate_limit_payloads(payload)
  end

  defp rate_limits_from_payload(_payload), do: nil

  defp rate_limit_payloads(payload) when is_map(payload) do
    Map.values(payload)
    |> Enum.reduce_while(nil, fn
      value, nil ->
        case rate_limits_from_payload(value) do
          nil -> {:cont, nil}
          rate_limits -> {:halt, rate_limits}
        end

      _value, result ->
        {:halt, result}
    end)
  end

  defp rate_limit_payloads(payload) when is_list(payload) do
    payload
    |> Enum.reduce_while(nil, fn
      value, nil ->
        case rate_limits_from_payload(value) do
          nil -> {:cont, nil}
          rate_limits -> {:halt, rate_limits}
        end

      _value, result ->
        {:halt, result}
    end)
  end

  defp rate_limits_map?(payload) when is_map(payload) do
    limit_id =
      Map.get(payload, "limit_id") ||
        Map.get(payload, :limit_id) ||
        Map.get(payload, "limit_name") ||
        Map.get(payload, :limit_name)

    has_buckets =
      Enum.any?(
        ["primary", :primary, "secondary", :secondary, "credits", :credits],
        &Map.has_key?(payload, &1)
      )

    !is_nil(limit_id) and has_buckets
  end

  defp rate_limits_map?(_payload), do: false

  defp explicit_map_at_paths(payload, paths) when is_map(payload) and is_list(paths) do
    Enum.find_value(paths, fn path ->
      value = map_at_path(payload, path)

      if is_map(value) and integer_token_map?(value), do: value
    end)
  end

  defp explicit_map_at_paths(_payload, _paths), do: nil

  defp map_at_path(payload, path) when is_map(payload) and is_list(path) do
    Enum.reduce_while(path, payload, fn key, acc ->
      if is_map(acc) and Map.has_key?(acc, key) do
        {:cont, Map.get(acc, key)}
      else
        {:halt, nil}
      end
    end)
  end

  defp map_at_path(_payload, _path), do: nil

  defp integer_token_map?(payload) do
    token_fields = [
      :input_tokens,
      :output_tokens,
      :total_tokens,
      :prompt_tokens,
      :completion_tokens,
      :inputTokens,
      :outputTokens,
      :totalTokens,
      :promptTokens,
      :completionTokens,
      "input_tokens",
      "output_tokens",
      "total_tokens",
      "prompt_tokens",
      "completion_tokens",
      "inputTokens",
      "outputTokens",
      "totalTokens",
      "promptTokens",
      "completionTokens"
    ]

    token_fields
    |> Enum.any?(fn field ->
      value = payload_get(payload, field)
      !is_nil(integer_like(value))
    end)
  end

  defp get_token_usage(usage, :input),
    do:
      payload_get(usage, [
        "input_tokens",
        "prompt_tokens",
        :input_tokens,
        :prompt_tokens,
        :input,
        "promptTokens",
        :promptTokens,
        "inputTokens",
        :inputTokens
      ])

  defp get_token_usage(usage, :output),
    do:
      payload_get(usage, [
        "output_tokens",
        "completion_tokens",
        :output_tokens,
        :completion_tokens,
        :output,
        :completion,
        "outputTokens",
        :outputTokens,
        "completionTokens",
        :completionTokens
      ])

  defp get_token_usage(usage, :total),
    do:
      payload_get(usage, [
        "total_tokens",
        "total",
        :total_tokens,
        :total,
        "totalTokens",
        :totalTokens
      ])

  defp payload_get(payload, fields) when is_list(fields) do
    Enum.find_value(fields, fn field -> map_integer_value(payload, field) end)
  end

  defp payload_get(payload, field), do: map_integer_value(payload, field)

  defp map_integer_value(payload, field) do
    if is_map(payload) do
      value = Map.get(payload, field)
      integer_like(value)
    else
      nil
    end
  end

  defp running_seconds(%DateTime{} = started_at, %DateTime{} = now) do
    max(0, DateTime.diff(now, started_at, :second))
  end

  defp running_seconds(_started_at, _now), do: 0

  defp integer_like(value) when is_integer(value) and value >= 0, do: value

  defp integer_like(value) when is_binary(value) do
    case Integer.parse(String.trim(value)) do
      {num, _} when num >= 0 -> num
      _ -> nil
    end
  end

  defp integer_like(_value), do: nil
end

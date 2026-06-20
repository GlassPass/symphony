defmodule SymphonyElixir.Runtime.Droid do
  @moduledoc false

  require Logger

  alias SymphonyElixir.{Config, PathSafety, SSH}

  @port_line_bytes 1_048_576
  @termination_grace_ms 50
  @identity_marker "__SYMPHONY_DROID_IDENTITY__"
  @branch_marker "__SYMPHONY_DROID_BRANCH__"
  @exit_marker "__SYMPHONY_DROID_EXIT__"
  @jsonrpc_initialize_id "symphony-droid-init"
  @jsonrpc_load_session_id "symphony-droid-load-session"
  @jsonrpc_add_user_message_id "symphony-droid-add-user-message"
  @jsonrpc_close_session_id "symphony-droid-close-session"
  # Factory stream envelope constants observed from live droid v0.151.0.
  @factory_api_version "1.0.0"
  @factory_protocol_version "1.86.0"
  @planning_spec_reasoning_effort "high"
  @planning_autonomy_level "high"
  @jsonrpc_idle_guard_min_ms 100
  @jsonrpc_idle_guard_max_ms 60_000
  @jsonrpc_terminal_close_drain_ms 250
  @parked_result_contract "symphony_droid_parked_result_v1"
  @parked_resume_marker "symphony:droid-parked-resume"
  @permission_never_comment "Symphony is running unattended with approval_policy: never, so this permission request was denied."
  @permission_routine_comment "Symphony initialized Planning with autonomyLevel=high; this residual low/medium permission request was approved once."
  @permission_exit_spec_mode_comment "Approved ExitSpecMode for this non-interactive Planning spec turn after capturing the plan."
  @permission_exit_spec_mode_human_approved_comment "Human approved this parked Planning spec; approving the fresh ExitSpecMode after capturing the plan."
  @permission_human_approved_comment "Human approved this parked beyond-high permission; proceeding once."
  @permission_human_denied_comment "Human denied this parked beyond-high permission request."
  @plan_approval_accept_text "the previously proposed plan is approved as-is; call ExitSpecMode now"

  @type session :: %{
          required(:runtime_adapter) => String.t(),
          optional(:workspace) => Path.t(),
          optional(:worker_host) => String.t() | nil,
          optional(:session_root_id) => String.t(),
          optional(:session_id) => String.t(),
          optional(:log_path) => Path.t(),
          optional(:pid_path) => Path.t(),
          optional(:port) => port()
        }

  @spec start_session(Path.t(), keyword()) :: {:ok, session()} | {:error, term()}
  def start_session(workspace, opts \\ []) do
    worker_host = Keyword.get(opts, :worker_host)

    with {:ok, expanded_workspace} <- validate_workspace_cwd(workspace, worker_host) do
      {:ok,
       %{
         runtime_adapter: "droid",
         workspace: expanded_workspace,
         worker_host: worker_host,
         session_root_id: "droid-root-#{System.unique_integer([:positive])}"
       }}
    end
  end

  @spec run_turn(session(), String.t(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def run_turn(session, prompt, issue, opts \\ []) do
    on_message = Keyword.get(opts, :on_message, &default_on_message/1)
    session_id = droid_session_id(issue)
    attempt = Keyword.get(opts, :attempt, 1)

    case Config.droid_runtime_settings() do
      {:ok, settings} ->
        run_droid_exec(session, settings, prompt, issue, attempt, session_id, on_message)

      {:error, reason} ->
        metadata = base_metadata(session, issue, session_id, attempt, nil, nil, nil)
        emit_message(on_message, :startup_failed, metadata, %{reason: reason})
        {:error, reason}
    end
  end

  @spec stop_session(session()) :: :ok
  def stop_session(session) when is_map(session) do
    session
    |> cleanup_context_from_session()
    |> stop_cleanup_context()

    clear_active_cleanup_context(session)
    :ok
  end

  def stop_session(_session), do: :ok

  defp run_droid_exec(session, settings, prompt, issue, attempt, session_id, on_message) do
    workspace = session.workspace
    issue_identifier = issue_identifier(issue)
    issue_state = issue_state(issue)
    log_path = droid_log_path(workspace, issue_identifier, session_id)
    argv = droid_argv(settings, workspace, prompt, issue_identifier, issue_state, session_id)
    argv_for_log = droid_argv(settings, workspace, :redacted_prompt, issue_identifier, issue_state, session_id)
    metadata = base_metadata(session, issue, session_id, attempt, settings, log_path, argv_for_log)

    emit_message(on_message, :session_started, metadata, %{payload: %{argv: argv_for_log}})

    Logger.info(
      "Droid session started for issue_id=#{issue_id_for_log(issue)} issue_identifier=#{issue_identifier} session_id=#{session_id} worker_host=#{worker_host_for_log(session.worker_host)} model=#{settings.model}"
    )

    started_at_ms = System.monotonic_time(:millisecond)

    cleanup_context = %{
      worker_host: session.worker_host,
      pid_path: droid_pid_path(log_path),
      session_id: session_id
    }

    case start_port(session, settings, argv, log_path, issue, session_id) do
      {:ok, port} ->
        track_active_cleanup_context(session, Map.put(cleanup_context, :port, port))

        if planning_state?(issue_state) do
          await_planning_jsonrpc_completion(port, settings, prompt, issue, started_at_ms, metadata, on_message, cleanup_context)
        else
          await_completion(port, settings, "", started_at_ms, metadata, on_message, cleanup_context)
        end

      {:error, reason} ->
        emit_message(on_message, :startup_failed, metadata, %{reason: reason})
        {:error, reason}
    end
  end

  defp await_planning_jsonrpc_completion(port, settings, prompt, issue, started_at_ms, metadata, on_message, cleanup_context) do
    resume = planning_parked_resume(issue, prompt)

    state = initial_jsonrpc_state(settings, resume)

    if is_map(resume) do
      await_planning_jsonrpc_resume(port, settings, resume, started_at_ms, metadata, on_message, cleanup_context, state)
    else
      await_planning_jsonrpc_start(port, settings, prompt, issue, started_at_ms, metadata, on_message, cleanup_context, state)
    end
  end

  defp initial_jsonrpc_state(settings, resume) do
    %{
      output: "",
      pending_line: "",
      session_id: parked_resume_session_id(resume),
      model_id: planning_spec_model(settings),
      text_chunks: [],
      structured_output: %{},
      usage: %{},
      completed?: false,
      close_sent?: false,
      idle_guard_started_at_ms: nil,
      idle_guard_reason: nil,
      planning_spec_path: true,
      plan_approval: planning_plan_approval_mode(settings),
      planning_resume: resume,
      plan_approval_resume_decision: plan_approval_resume_decision(resume),
      permission_resume_decision: permission_resume_decision(resume),
      parked_result: nil
    }
  end

  defp await_planning_jsonrpc_start(port, settings, prompt, issue, started_at_ms, metadata, on_message, cleanup_context, state) do
    with :ok <- send_jsonrpc_message(port, initialize_session_message(settings, metadata.workspace_path, issue)),
         {:ok, state} <-
           await_jsonrpc_initialization(port, settings, started_at_ms, metadata, on_message, cleanup_context, state),
         :ok <- send_jsonrpc_message(port, add_user_message_message(prompt)) do
      await_jsonrpc_completion(port, settings, started_at_ms, metadata, on_message, cleanup_context, state)
    else
      {:error, reason} ->
        fail_jsonrpc_startup(port, started_at_ms, metadata, on_message, cleanup_context, reason)
    end
  end

  defp await_planning_jsonrpc_resume(port, settings, resume, started_at_ms, metadata, on_message, cleanup_context, state) do
    session_id = Map.fetch!(resume, "session_id")
    answer = Map.fetch!(resume, "answer")

    with :ok <- send_jsonrpc_message(port, load_session_message(session_id)),
         {:ok, state} <-
           await_jsonrpc_load_session(port, settings, started_at_ms, metadata, on_message, cleanup_context, state),
         :ok <- send_jsonrpc_message(port, add_user_message_message(answer)) do
      await_jsonrpc_completion(port, settings, started_at_ms, metadata, on_message, cleanup_context, state)
    else
      {:error, reason} ->
        fail_jsonrpc_startup(port, started_at_ms, metadata, on_message, cleanup_context, reason)
    end
  end

  defp fail_jsonrpc_startup(port, started_at_ms, metadata, on_message, cleanup_context, reason) do
    duration_ms = System.monotonic_time(:millisecond) - started_at_ms
    stop_port(port, cleanup_context)
    emit_message(on_message, :turn_failed, metadata, %{reason: reason, duration_ms: duration_ms})
    {:error, reason}
  end

  defp await_jsonrpc_initialization(port, settings, started_at_ms, metadata, on_message, cleanup_context, state) do
    await_jsonrpc_response(
      port,
      @jsonrpc_initialize_id,
      :droid_jsonrpc_initialize_timeout,
      settings,
      started_at_ms,
      metadata,
      on_message,
      cleanup_context,
      state
    )
  end

  defp await_jsonrpc_load_session(port, settings, started_at_ms, metadata, on_message, cleanup_context, state) do
    await_jsonrpc_response(
      port,
      @jsonrpc_load_session_id,
      :droid_jsonrpc_load_session_timeout,
      settings,
      started_at_ms,
      metadata,
      on_message,
      cleanup_context,
      state
    )
  end

  defp await_jsonrpc_response(
         port,
         expected_id,
         timeout_reason,
         settings,
         started_at_ms,
         metadata,
         on_message,
         cleanup_context,
         state
       ) do
    elapsed_ms = System.monotonic_time(:millisecond) - started_at_ms
    remaining_ms = settings.turn_timeout_ms - elapsed_ms

    if remaining_ms <= 0 do
      {:error, timeout_reason}
    else
      receive_timeout_ms = min(heartbeat_interval_ms(settings), remaining_ms)

      receive do
        {^port, {:data, {:eol, chunk}}} ->
          line = state.pending_line <> to_string(chunk)
          state = %{state | pending_line: "", output: state.output <> line <> "\n"}
          previous_metadata = metadata
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(state.output, duration_ms, metadata)
          emit_new_runtime_evidence_notifications(on_message, previous_metadata, metadata)
          emit_output_activity(on_message, metadata, duration_ms)

          case Jason.decode(to_string(line)) do
            {:ok, %{"id" => ^expected_id, "result" => result}} ->
              {:ok, maybe_put_jsonrpc_session_id(state, jsonrpc_session_id(result))}

            {:ok, %{"id" => _id, "error" => error}} ->
              {:error, {:droid_jsonrpc_error, error}}

            _ ->
              case handle_jsonrpc_line(port, line, metadata, on_message, state) do
                {:ok, state} ->
                  await_jsonrpc_response(
                    port,
                    expected_id,
                    timeout_reason,
                    settings,
                    started_at_ms,
                    metadata,
                    on_message,
                    cleanup_context,
                    state
                  )

                {:parked, _state} ->
                  {:error, {:droid_jsonrpc_parked_before_response, expected_id}}

                {:terminal, _state} ->
                  {:error, {:droid_jsonrpc_terminal_before_response, expected_id}}

                {:error, reason, _state} ->
                  {:error, reason}
              end
          end

        {^port, {:data, {:noeol, chunk}}} ->
          state = %{state | pending_line: state.pending_line <> to_string(chunk)}

          await_jsonrpc_response(
            port,
            expected_id,
            timeout_reason,
            settings,
            started_at_ms,
            metadata,
            on_message,
            cleanup_context,
            state
          )

        {^port, {:exit_status, status}} ->
          {:error, {:droid_exit_status, status}}
      after
        receive_timeout_ms ->
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(state.output <> state.pending_line, duration_ms, metadata)
          emit_heartbeat(on_message, metadata, settings, duration_ms)

          await_jsonrpc_response(
            port,
            expected_id,
            timeout_reason,
            settings,
            started_at_ms,
            metadata,
            on_message,
            cleanup_context,
            state
          )
      end
    end
  end

  defp await_jsonrpc_completion(port, settings, started_at_ms, metadata, on_message, cleanup_context, state) do
    elapsed_ms = System.monotonic_time(:millisecond) - started_at_ms
    remaining_ms = settings.turn_timeout_ms - elapsed_ms

    if remaining_ms <= 0 do
      handle_turn_timeout(
        port,
        settings.turn_timeout_ms,
        state.output <> state.pending_line,
        started_at_ms,
        metadata,
        on_message,
        cleanup_context
      )
    else
      receive_timeout_ms = min(heartbeat_interval_ms(settings), remaining_ms)

      receive do
        {^port, {:data, {:eol, chunk}}} ->
          line = state.pending_line <> to_string(chunk)
          state = %{state | pending_line: "", output: state.output <> line <> "\n"}
          previous_metadata = metadata
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(state.output, duration_ms, metadata)
          emit_new_runtime_evidence_notifications(on_message, previous_metadata, metadata)
          emit_output_activity(on_message, metadata, duration_ms)

          case handle_jsonrpc_line(port, line, metadata, on_message, state) do
            {:ok, state} ->
              await_jsonrpc_completion(port, settings, started_at_ms, metadata, on_message, cleanup_context, state)

            {:terminal, state} ->
              complete_jsonrpc_terminal_planning_turn(port, settings, started_at_ms, metadata, on_message, cleanup_context, state)

            {:parked, state} ->
              complete_jsonrpc_parked_planning_turn(port, settings, started_at_ms, metadata, on_message, cleanup_context, state)

            {:error, reason, state} ->
              stop_port(port, cleanup_context)
              emit_message(on_message, :turn_failed, metadata, %{reason: reason, raw: state.output})
              {:error, reason}
          end

        {^port, {:data, {:noeol, chunk}}} ->
          state = %{state | pending_line: state.pending_line <> to_string(chunk)}

          await_jsonrpc_completion(
            port,
            settings,
            started_at_ms,
            metadata,
            on_message,
            cleanup_context,
            state
          )

        {^port, {:exit_status, status}} ->
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          state = %{state | output: state.output <> state.pending_line, pending_line: ""}
          handle_jsonrpc_exit_status(status, duration_ms, metadata, state, on_message)
      after
        receive_timeout_ms ->
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(state.output <> state.pending_line, duration_ms, metadata)

          case jsonrpc_idle_guard_expired?(state, settings, duration_ms) do
            {:expired, reason, guard_elapsed_ms} ->
              handle_jsonrpc_idle_guard_timeout(
                port,
                state,
                reason,
                guard_elapsed_ms,
                duration_ms,
                metadata,
                on_message,
                cleanup_context
              )

            :ok ->
              emit_heartbeat(on_message, metadata, settings, duration_ms)

              await_jsonrpc_completion(
                port,
                settings,
                started_at_ms,
                metadata,
                on_message,
                cleanup_context,
                state
              )
          end
      end
    end
  end

  defp handle_jsonrpc_idle_guard_timeout(
         port,
         state,
         guard_reason,
         guard_elapsed_ms,
         duration_ms,
         metadata,
         on_message,
         cleanup_context
       ) do
    state = ensure_jsonrpc_close_sent(port, state)
    await_jsonrpc_guard_close(port, cleanup_context, 250)

    reason = {:droid_jsonrpc_idle_without_completion, guard_reason}

    emit_message(on_message, :turn_failed, metadata, %{
      reason: reason,
      raw: state.output <> state.pending_line,
      duration_ms: duration_ms,
      payload: %{
        "error" => %{
          "message" => "droid JSON-RPC turn reached idle without completion",
          "guard_reason" => to_string(guard_reason),
          "guard_elapsed_ms" => guard_elapsed_ms
        },
        "raw" => state.output <> state.pending_line
      }
    })

    {:error, reason}
  end

  defp await_jsonrpc_guard_close(port, cleanup_context, remaining_ms) when remaining_ms <= 0 do
    stop_port(port, cleanup_context)
  end

  defp await_jsonrpc_guard_close(port, cleanup_context, remaining_ms) do
    started_ms = System.monotonic_time(:millisecond)

    receive do
      {^port, {:exit_status, _status}} ->
        :ok

      {^port, {:data, _chunk}} ->
        elapsed_ms = System.monotonic_time(:millisecond) - started_ms
        await_jsonrpc_guard_close(port, cleanup_context, remaining_ms - elapsed_ms)
    after
      remaining_ms ->
        stop_port(port, cleanup_context)
    end
  end

  defp drain_jsonrpc_terminal_close(port, remaining_ms, output \\ "")

  defp drain_jsonrpc_terminal_close(_port, remaining_ms, output) when remaining_ms <= 0 do
    {{:error, :droid_jsonrpc_terminal_close_timeout}, output}
  end

  defp drain_jsonrpc_terminal_close(port, remaining_ms, output) do
    started_ms = System.monotonic_time(:millisecond)

    receive do
      {^port, {:exit_status, 0}} ->
        {{:ok, 0}, output}

      {^port, {:exit_status, status}} ->
        {{:error, {:droid_exit_status, status}}, output}

      {^port, {:data, {:eol, chunk}}} ->
        elapsed_ms = System.monotonic_time(:millisecond) - started_ms
        drain_jsonrpc_terminal_close(port, remaining_ms - elapsed_ms, output <> to_string(chunk) <> "\n")

      {^port, {:data, {:noeol, chunk}}} ->
        elapsed_ms = System.monotonic_time(:millisecond) - started_ms
        drain_jsonrpc_terminal_close(port, remaining_ms - elapsed_ms, output <> to_string(chunk))

      {^port, {:data, chunk}} ->
        elapsed_ms = System.monotonic_time(:millisecond) - started_ms
        drain_jsonrpc_terminal_close(port, remaining_ms - elapsed_ms, output <> to_string(chunk))
    after
      remaining_ms ->
        {{:error, :droid_jsonrpc_terminal_close_timeout}, output}
    end
  end

  defp jsonrpc_terminal_close_drain_ms(_settings), do: @jsonrpc_terminal_close_drain_ms

  defp terminal_close_exit_code({:ok, exit_code}), do: exit_code
  defp terminal_close_exit_code({:error, {:droid_exit_status, exit_code}}), do: exit_code
  defp terminal_close_exit_code({:error, _reason}), do: nil

  defp handle_jsonrpc_line(port, line, metadata, on_message, state) do
    case Jason.decode(to_string(line)) do
      {:ok, %{"id" => _id, "error" => error}} ->
        {:error, {:droid_jsonrpc_error, error}, state}

      {:ok, %{"id" => @jsonrpc_initialize_id, "result" => result}} ->
        {:ok, %{state | session_id: jsonrpc_session_id(result) || state.session_id}}

      {:ok, %{"method" => "droid.ask_user", "id" => _id, "params" => params} = payload} ->
        case ask_user_parked_result(params, state) do
          {:ok, parked_result} ->
            emit_message(on_message, :tool_input_parked, metadata, %{
              payload: payload,
              raw: line,
              kind: "ask_user",
              session_id: Map.get(parked_result, "session_id")
            })

            {:parked, %{state | parked_result: parked_result}}

          {:error, reason} ->
            {:error, reason, state}
        end

      {:ok, %{"method" => "droid.request_permission", "id" => id} = payload} ->
        decision = request_permission_decision(payload, state)

        if permission_should_park?(decision, state) do
          case permission_parked_result(payload, state) do
            {:ok, parked_result} ->
              Logger.warning(
                "Droid JSON-RPC request_permission parked for human decision issue_identifier=#{Map.get(metadata, :issue_identifier)} tool_names=#{inspect(permission_tool_names(payload))}"
              )

              emit_message(on_message, :permission_parked_for_human, metadata, %{
                payload: payload,
                raw: line,
                kind: Map.get(parked_result, "kind") || "permission_escalation",
                session_id: Map.get(parked_result, "session_id"),
                reason: decision.reason
              })

              {:parked, %{state | parked_result: parked_result}}

            {:error, reason} ->
              {:error, reason, state}
          end
        else
          state = maybe_put_exitspecmode_structured_output(state, payload, decision)
          response = %{"selectedOption" => decision.selected_option, "comment" => decision.comment}
          :ok = send_jsonrpc_response(port, id, response)

          log_permission_decision(decision, payload, metadata)

          emit_message(on_message, decision.event, metadata, %{
            payload: payload,
            raw: line,
            decision: decision.selected_option,
            reason: decision.reason
          })

          state =
            state
            |> maybe_consume_permission_resume_decision(decision)
            |> maybe_consume_plan_approval_resume_decision(decision)
            |> then(fn state ->
              if decision.selected_option == "cancel" do
                maybe_start_jsonrpc_idle_guard(state, :permission_denied)
              else
                mark_jsonrpc_progress(state)
              end
            end)

          if decision.reason in [:exit_spec_mode_approved, :exit_spec_mode_human_approved] do
            {:terminal, state}
          else
            {:ok, state}
          end
        end

      {:ok, %{"method" => "droid.session_notification"} = payload} ->
        state = handle_jsonrpc_notification(port, payload, state)

        emit_message(on_message, :notification, metadata, %{
          payload: payload,
          raw: line
        })

        {:ok, state}

      {:ok, %{"method" => _method} = payload} ->
        emit_message(on_message, :notification, metadata, %{
          payload: payload,
          raw: line
        })

        {:ok, state}

      {:ok, _payload} ->
        {:ok, state}

      {:error, _reason} ->
        {:ok, state}
    end
  end

  defp handle_jsonrpc_notification(port, payload, state) do
    params = Map.get(payload, "params") || %{}
    notification = Map.get(params, "notification") || %{}
    type = Map.get(notification, "type")

    state =
      state
      |> maybe_put_jsonrpc_session_id(first_string(params, ["sessionId", "session_id"]))
      |> maybe_append_jsonrpc_text(type, notification)
      |> maybe_put_jsonrpc_structured_output(type, notification)
      |> maybe_put_jsonrpc_usage(type, notification)
      |> maybe_update_jsonrpc_idle_guard(type, notification)

    if jsonrpc_turn_completed?(type) do
      state = %{state | completed?: true} |> clear_jsonrpc_idle_guard() |> mark_jsonrpc_progress()

      if state.close_sent? do
        state
      else
        ensure_jsonrpc_close_sent(port, state)
      end
    else
      state
    end
  end

  defp handle_jsonrpc_exit_status(status, duration_ms, metadata, state, on_message) do
    execution_identity = parse_execution_identity(state.output)
    branch = parse_branch(state.output)
    exit_code = parse_exit_code(state.output) || status

    metadata =
      metadata
      |> Map.put(:duration_ms, duration_ms)
      |> Map.put(:exit_code, exit_code)
      |> Map.put(:session_id, state.session_id || metadata.session_id)
      |> Map.put(:model_id, state.model_id)
      |> maybe_put(:execution_identity, execution_identity)
      |> maybe_put(:branch, branch)

    cond do
      status != 0 ->
        reason = {:droid_exit_status, status}

        emit_message(on_message, :turn_failed, metadata, %{
          reason: reason,
          raw: state.output,
          payload: %{"error" => %{"message" => "droid exec exited #{status}"}, "raw" => state.output}
        })

        {:error, reason}

      not state.completed? ->
        reason = :droid_jsonrpc_incomplete

        emit_message(on_message, :turn_failed, metadata, %{
          reason: reason,
          raw: state.output,
          payload: %{"error" => %{"message" => "droid JSON-RPC turn ended before completion"}, "raw" => state.output}
        })

        {:error, reason}

      true ->
        payload = jsonrpc_completed_payload(state)
        summary = Map.fetch!(payload, "summary")
        status = Map.fetch!(payload, "status")

        emit_message(on_message, :turn_completed, metadata, %{
          payload: payload,
          raw: state.output,
          usage: state.usage,
          summary: summary,
          structured_output: Map.fetch!(payload, "result"),
          status: status
        })

        {:ok,
         %{
           result: Map.fetch!(payload, "result"),
           summary: summary,
           status: status,
           session_id: metadata.session_id,
           model_id: state.model_id,
           usage: state.usage,
           log_path: metadata.log_path,
           exit_code: exit_code,
           duration_ms: duration_ms,
           execution_identity: execution_identity,
           branch: branch
         }}
    end
  end

  defp complete_jsonrpc_terminal_planning_turn(port, settings, started_at_ms, metadata, on_message, cleanup_context, state) do
    duration_ms = System.monotonic_time(:millisecond) - started_at_ms
    payload = jsonrpc_completed_payload(%{state | completed?: true})
    result = Map.fetch!(payload, "result")
    summary = Map.fetch!(payload, "summary")
    status = Map.fetch!(payload, "status")
    raw_output = state.output <> state.pending_line

    execution_identity = parse_execution_identity(raw_output)
    branch = parse_branch(raw_output)

    metadata =
      raw_output
      |> output_metadata(duration_ms, metadata)
      |> Map.put(:session_id, state.session_id || metadata.session_id)
      |> Map.put(:model_id, state.model_id)
      |> maybe_put(:execution_identity, execution_identity)
      |> maybe_put(:branch, branch)

    case write_planning_phase_result(metadata, result) do
      :ok ->
        {close_result, close_output} = close_and_stop_jsonrpc_terminal(port, settings, cleanup_context, state)
        raw_output = raw_output <> close_output
        duration_ms = System.monotonic_time(:millisecond) - started_at_ms
        exit_code = terminal_close_exit_code(close_result) || parse_exit_code(raw_output)

        metadata =
          raw_output
          |> output_metadata(duration_ms, metadata)
          |> maybe_put(:exit_code, exit_code)

        emit_message(on_message, :turn_completed, metadata, %{
          payload: payload,
          raw: raw_output,
          usage: state.usage,
          summary: summary,
          structured_output: result,
          status: status,
          planning_spec_complete: true
        })

        {:ok,
         %{
           result: result,
           summary: summary,
           status: status,
           session_id: metadata.session_id,
           model_id: state.model_id,
           usage: state.usage,
           log_path: metadata.log_path,
           exit_code: exit_code,
           duration_ms: duration_ms,
           execution_identity: execution_identity,
           branch: branch,
           planning_spec_complete: true
         }}

      {:error, reason} ->
        {close_result, close_output} = close_and_stop_jsonrpc_terminal(port, settings, cleanup_context, state)
        raw_output = raw_output <> close_output
        duration_ms = System.monotonic_time(:millisecond) - started_at_ms
        exit_code = terminal_close_exit_code(close_result) || parse_exit_code(raw_output)

        metadata =
          raw_output
          |> output_metadata(duration_ms, metadata)
          |> maybe_put(:exit_code, exit_code)

        fail_jsonrpc_terminal_planning_turn(
          on_message,
          metadata,
          raw_output,
          {:planning_phase_result_write_failed, reason},
          "failed to write planning phase-result.json"
        )
    end
  end

  defp complete_jsonrpc_parked_planning_turn(port, settings, started_at_ms, metadata, on_message, cleanup_context, state) do
    duration_ms = System.monotonic_time(:millisecond) - started_at_ms
    result = state.parked_result || %{}
    summary = first_string(result, ["summary"]) || "Planning paused for human input"
    raw_output = state.output <> state.pending_line

    execution_identity = parse_execution_identity(raw_output)
    branch = parse_branch(raw_output)

    metadata =
      raw_output
      |> output_metadata(duration_ms, metadata)
      |> Map.put(:session_id, Map.get(result, "session_id") || state.session_id || metadata.session_id)
      |> Map.put(:model_id, state.model_id)
      |> maybe_put(:execution_identity, execution_identity)
      |> maybe_put(:branch, branch)

    case write_planning_parked_phase_result(metadata, result) do
      :ok ->
        {close_result, close_output} = close_and_stop_jsonrpc_terminal(port, settings, cleanup_context, state)
        raw_output = raw_output <> close_output
        duration_ms = System.monotonic_time(:millisecond) - started_at_ms
        exit_code = terminal_close_exit_code(close_result) || parse_exit_code(raw_output)

        metadata =
          raw_output
          |> output_metadata(duration_ms, metadata)
          |> maybe_put(:exit_code, exit_code)

        payload = %{
          "session_id" => metadata.session_id,
          "model_id" => state.model_id,
          "status" => "needs_input",
          "summary" => summary,
          "usage" => state.usage,
          "result" => result
        }

        emit_message(on_message, :turn_completed, metadata, %{
          payload: payload,
          raw: raw_output,
          usage: state.usage,
          summary: summary,
          structured_output: result,
          status: "needs_input",
          planning_spec_complete: true,
          planning_spec_parked: true
        })

        {:ok,
         %{
           result: result,
           summary: summary,
           status: "needs_input",
           session_id: metadata.session_id,
           model_id: state.model_id,
           usage: state.usage,
           log_path: metadata.log_path,
           exit_code: exit_code,
           duration_ms: duration_ms,
           execution_identity: execution_identity,
           branch: branch,
           planning_spec_complete: true,
           planning_spec_parked: true
         }}

      {:error, reason} ->
        {close_result, close_output} = close_and_stop_jsonrpc_terminal(port, settings, cleanup_context, state)

        raw_output = raw_output <> close_output
        duration_ms = System.monotonic_time(:millisecond) - started_at_ms
        exit_code = terminal_close_exit_code(close_result) || parse_exit_code(raw_output)

        metadata =
          raw_output
          |> output_metadata(duration_ms, metadata)
          |> maybe_put(:exit_code, exit_code)

        fail_jsonrpc_terminal_planning_turn(
          on_message,
          metadata,
          raw_output,
          {:planning_phase_result_write_failed, reason},
          "failed to write parked planning phase-result.json"
        )
    end
  end

  defp close_and_stop_jsonrpc_terminal(port, settings, cleanup_context, state) do
    ensure_jsonrpc_close_sent(port, state)
    {close_result, close_output} = drain_jsonrpc_terminal_close(port, jsonrpc_terminal_close_drain_ms(settings))
    stop_port(port, cleanup_context)
    {close_result, close_output}
  end

  defp fail_jsonrpc_terminal_planning_turn(on_message, metadata, raw_output, reason, message) do
    emit_message(on_message, :turn_failed, metadata, %{
      reason: reason,
      raw: raw_output,
      payload: %{
        "error" => %{"message" => message},
        "raw" => raw_output
      }
    })

    {:error, reason}
  end

  defp write_planning_phase_result(%{workspace_path: workspace, worker_host: worker_host}, result)
       when is_binary(workspace) and is_map(result) do
    phase_result = planning_phase_result_payload(result)
    encoded = Jason.encode!(phase_result)

    case worker_host do
      worker_host when is_binary(worker_host) and worker_host != "" ->
        write_remote_phase_result(worker_host, workspace, encoded)

      _ ->
        write_local_phase_result(workspace, encoded)
    end
  end

  defp write_planning_phase_result(_metadata, _result), do: {:error, :invalid_planning_phase_result}

  defp write_planning_parked_phase_result(%{workspace_path: workspace, worker_host: worker_host}, result)
       when is_binary(workspace) and is_map(result) do
    encoded = Jason.encode!(result)

    case worker_host do
      worker_host when is_binary(worker_host) and worker_host != "" ->
        write_remote_phase_result(worker_host, workspace, encoded)

      _ ->
        write_local_phase_result(workspace, encoded)
    end
  end

  defp write_planning_parked_phase_result(_metadata, _result), do: {:error, :invalid_planning_phase_result}

  defp planning_phase_result_payload(result) when is_map(result) do
    title = first_string(result, ["title"])
    summary = first_string(result, ["summary", "title"]) || "Planning spec approved"
    plan = first_string(result, ["plan", "workpad"]) || summary

    %{
      "phase" => "planning",
      "outcome" => "complete",
      "summary" => summary,
      "plan" => plan,
      "workpad" => plan
    }
    |> maybe_put("title", title)
  end

  defp write_local_phase_result(workspace, encoded) do
    phase_result_path = planning_phase_result_path(workspace)
    tmp_path = phase_result_tmp_path(phase_result_path)

    with :ok <- File.mkdir_p(Path.dirname(phase_result_path)),
         :ok <- File.write(tmp_path, encoded),
         :ok <- File.rename(tmp_path, phase_result_path) do
      :ok
    else
      {:error, reason} ->
        File.rm(tmp_path)
        {:error, reason}
    end
  end

  defp write_remote_phase_result(worker_host, workspace, encoded) do
    phase_result_path = planning_phase_result_path(workspace)
    tmp_path = phase_result_tmp_path(phase_result_path)
    command = remote_phase_result_write_script(phase_result_path, tmp_path, encoded)

    case SSH.run(worker_host, command, stderr_to_stdout: true) do
      {:ok, {_output, 0}} -> :ok
      {:ok, {output, status}} -> {:error, {:ssh_exit_status, status, String.slice(output, 0, 1_000)}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp remote_phase_result_write_script(phase_result_path, tmp_path, encoded) do
    [
      "mkdir -p #{shell_escape(Path.dirname(phase_result_path))}",
      "tmp=#{shell_escape(tmp_path)}",
      "dest=#{shell_escape(phase_result_path)}",
      "printf '%s' #{shell_escape(encoded)} > \"$tmp\"",
      "mv \"$tmp\" \"$dest\""
    ]
    |> Enum.join("\n")
  end

  defp planning_phase_result_path(workspace) do
    Path.join([workspace, ".symphony", "phase-result.json"])
  end

  defp phase_result_tmp_path(phase_result_path) do
    phase_result_path <> ".tmp-#{System.unique_integer([:positive])}"
  end

  defp validate_workspace_cwd(workspace, nil) when is_binary(workspace) do
    expanded_workspace = Path.expand(workspace)
    expanded_root = Path.expand(Config.settings!().workspace.root)
    expanded_root_prefix = expanded_root <> "/"

    with {:ok, canonical_workspace} <- PathSafety.canonicalize(expanded_workspace),
         {:ok, canonical_root} <- PathSafety.canonicalize(expanded_root) do
      canonical_root_prefix = canonical_root <> "/"

      cond do
        canonical_workspace == canonical_root ->
          {:error, {:invalid_workspace_cwd, :workspace_root, canonical_workspace}}

        String.starts_with?(canonical_workspace <> "/", canonical_root_prefix) ->
          {:ok, canonical_workspace}

        String.starts_with?(expanded_workspace <> "/", expanded_root_prefix) ->
          {:error, {:invalid_workspace_cwd, :symlink_escape, expanded_workspace, canonical_root}}

        true ->
          {:error, {:invalid_workspace_cwd, :outside_workspace_root, canonical_workspace, canonical_root}}
      end
    else
      {:error, {:path_canonicalize_failed, path, reason}} ->
        {:error, {:invalid_workspace_cwd, :path_unreadable, path, reason}}
    end
  end

  defp validate_workspace_cwd(workspace, worker_host)
       when is_binary(workspace) and is_binary(worker_host) do
    cond do
      String.trim(workspace) == "" ->
        {:error, {:invalid_workspace_cwd, :empty_remote_workspace, worker_host}}

      String.contains?(workspace, ["\n", "\r", <<0>>]) ->
        {:error, {:invalid_workspace_cwd, :invalid_remote_workspace, worker_host, workspace}}

      true ->
        {:ok, workspace}
    end
  end

  defp validate_workspace_cwd(workspace, _worker_host), do: {:error, {:invalid_runtime_workspace, workspace}}

  defp start_port(%{workspace: workspace, worker_host: nil}, settings, argv, log_path, issue, session_id) do
    with {:ok, executable} <- bash_executable() do
      command = launch_script(workspace, settings, argv, log_path, issue, session_id)

      port =
        Port.open(
          {:spawn_executable, String.to_charlist(executable)},
          [
            :binary,
            :exit_status,
            :stderr_to_stdout,
            args: [~c"-lc", String.to_charlist(command)],
            cd: String.to_charlist(workspace),
            line: @port_line_bytes
          ]
        )

      {:ok, port}
    end
  end

  defp start_port(%{workspace: workspace, worker_host: worker_host}, settings, argv, log_path, issue, session_id)
       when is_binary(worker_host) do
    command = launch_script(workspace, settings, argv, log_path, issue, session_id)
    SSH.start_port(worker_host, command, line: @port_line_bytes)
  end

  defp await_completion(port, settings, output, started_at_ms, metadata, on_message, cleanup_context) do
    elapsed_ms = System.monotonic_time(:millisecond) - started_at_ms
    remaining_ms = settings.turn_timeout_ms - elapsed_ms

    if remaining_ms <= 0 do
      handle_turn_timeout(port, settings.turn_timeout_ms, output, started_at_ms, metadata, on_message, cleanup_context)
    else
      receive_timeout_ms = min(heartbeat_interval_ms(settings), remaining_ms)

      receive do
        {^port, {:data, {:eol, chunk}}} ->
          output = output <> to_string(chunk) <> "\n"
          previous_metadata = metadata
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(output, duration_ms, metadata)
          emit_new_runtime_evidence_notifications(on_message, previous_metadata, metadata)
          emit_output_activity(on_message, metadata, duration_ms)

          await_completion(
            port,
            settings,
            output,
            started_at_ms,
            metadata,
            on_message,
            cleanup_context
          )

        {^port, {:data, {:noeol, chunk}}} ->
          output = output <> to_string(chunk)
          previous_metadata = metadata
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(output, duration_ms, metadata)
          emit_new_runtime_evidence_notifications(on_message, previous_metadata, metadata)
          emit_output_activity(on_message, metadata, duration_ms)

          await_completion(
            port,
            settings,
            output,
            started_at_ms,
            metadata,
            on_message,
            cleanup_context
          )

        {^port, {:exit_status, status}} ->
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          handle_exit_status(status, output, duration_ms, metadata, on_message)
      after
        receive_timeout_ms ->
          duration_ms = System.monotonic_time(:millisecond) - started_at_ms
          metadata = output_metadata(output, duration_ms, metadata)
          emit_heartbeat(on_message, metadata, settings, duration_ms)

          await_completion(
            port,
            settings,
            output,
            started_at_ms,
            metadata,
            on_message,
            cleanup_context
          )
      end
    end
  end

  defp handle_turn_timeout(port, timeout_ms, output, started_at_ms, metadata, on_message, cleanup_context) do
    duration_ms = System.monotonic_time(:millisecond) - started_at_ms
    timeout_reason = "droid timed out after #{timeout_ms}ms"
    timeout_metadata = timeout_metadata(output, duration_ms, timeout_reason, metadata)

    stop_port(port, cleanup_context)

    reason = {:droid_timeout, timeout_ms}

    emit_timeout_identity_notification(on_message, timeout_metadata)

    emit_message(on_message, :turn_timed_out, timeout_metadata, %{
      reason: reason,
      timeout_reason: timeout_reason,
      duration_ms: duration_ms,
      raw: output,
      payload: %{timeout_ms: timeout_ms, duration_ms: duration_ms, timeout_reason: timeout_reason}
    })

    {:error, reason}
  end

  defp timeout_metadata(output, duration_ms, timeout_reason, metadata) do
    output
    |> output_metadata(duration_ms, metadata)
    |> Map.put(:timeout_reason, timeout_reason)
  end

  defp output_metadata(output, duration_ms, metadata) do
    execution_identity = parse_execution_identity(output)
    branch = parse_branch(output)
    exit_code = parse_exit_code(output)

    metadata
    |> Map.put(:duration_ms, duration_ms)
    |> maybe_put(:exit_code, exit_code)
    |> maybe_put(:execution_identity, execution_identity)
    |> maybe_put(:branch, branch)
  end

  defp heartbeat_interval_ms(settings) do
    read_timeout_ms = positive_integer_or(settings.read_timeout_ms, 5_000)

    case settings.stall_timeout_ms do
      stall_timeout_ms when is_integer(stall_timeout_ms) and stall_timeout_ms > 0 ->
        max(10, min(read_timeout_ms, max(1, div(stall_timeout_ms, 2))))

      _ ->
        max(10, read_timeout_ms)
    end
  end

  defp positive_integer_or(value, _fallback) when is_integer(value) and value > 0, do: value
  defp positive_integer_or(_value, fallback), do: fallback

  defp emit_heartbeat(on_message, metadata, settings, duration_ms) do
    emit_message(on_message, :notification, metadata, %{
      payload: %{
        "method" => "droid/heartbeat",
        "params" => %{
          status: "running",
          duration_ms: duration_ms,
          turn_timeout_ms: settings.turn_timeout_ms,
          stall_timeout_ms: settings.stall_timeout_ms
        }
      }
    })
  end

  defp emit_output_activity(on_message, metadata, duration_ms) do
    emit_message(on_message, :notification, metadata, %{
      payload: %{
        "method" => "droid/output_activity",
        "params" => %{
          status: "running",
          duration_ms: duration_ms
        }
      }
    })
  end

  defp emit_new_runtime_evidence_notifications(on_message, previous_metadata, updated_metadata) do
    if is_nil(Map.get(previous_metadata, :execution_identity)) and is_map(Map.get(updated_metadata, :execution_identity)) do
      emit_timeout_identity_notification(on_message, updated_metadata)
    end

    if is_nil(Map.get(previous_metadata, :branch)) and is_binary(Map.get(updated_metadata, :branch)) do
      emit_message(on_message, :notification, updated_metadata, %{
        payload: %{
          "method" => "droid/branch",
          "params" => %{branch: Map.get(updated_metadata, :branch)}
        }
      })
    end
  end

  defp emit_timeout_identity_notification(on_message, %{execution_identity: execution_identity} = metadata)
       when is_map(execution_identity) do
    emit_message(on_message, :notification, metadata, %{
      payload: %{
        "method" => "droid/execution_identity",
        "params" => execution_identity
      }
    })
  end

  defp emit_timeout_identity_notification(_on_message, _metadata), do: :ok

  defp handle_exit_status(status, output, duration_ms, metadata, on_message) do
    execution_identity = parse_execution_identity(output)
    branch = parse_branch(output)
    exit_code = parse_exit_code(output) || status

    metadata =
      metadata
      |> Map.put(:duration_ms, duration_ms)
      |> Map.put(:exit_code, exit_code)
      |> maybe_put(:execution_identity, execution_identity)
      |> maybe_put(:branch, branch)

    if is_map(execution_identity) do
      emit_message(on_message, :notification, metadata, %{
        payload: %{
          "method" => "droid/execution_identity",
          "params" => execution_identity
        }
      })
    end

    if status != 0 do
      reason = {:droid_exit_status, status}

      emit_message(on_message, :turn_failed, metadata, %{
        reason: reason,
        raw: output,
        payload: %{"error" => %{"message" => "droid exec exited #{status}"}, "raw" => output}
      })

      {:error, reason}
    else
      case normalize_droid_output(output, metadata) do
        {:ok, normalized} ->
          completed_metadata =
            metadata
            |> Map.put(:session_id, normalized.session_id)
            |> maybe_put(:model_id, normalized.model_id)

          emit_message(on_message, :turn_completed, completed_metadata, %{
            payload: normalized.payload,
            raw: normalized.raw,
            usage: normalized.usage,
            summary: normalized.summary,
            structured_output: normalized.structured_output,
            status: normalized.status
          })

          {:ok,
           %{
             result: normalized.structured_output,
             summary: normalized.summary,
             status: normalized.status,
             session_id: normalized.session_id,
             model_id: normalized.model_id,
             usage: normalized.usage,
             log_path: metadata.log_path,
             exit_code: exit_code,
             duration_ms: duration_ms,
             execution_identity: execution_identity,
             branch: branch
           }}

        {:error, reason} ->
          emit_message(on_message, :malformed, metadata, %{
            reason: reason,
            raw: output,
            payload: %{"error" => %{"message" => "invalid droid JSON output"}, "raw" => output}
          })

          emit_message(on_message, :turn_failed, metadata, %{reason: reason, raw: output})

          {:error, reason}
      end
    end
  end

  defp droid_argv(settings, workspace, prompt, issue_identifier, issue_state, session_id) do
    if planning_state?(issue_state) do
      planning_jsonrpc_argv(workspace, issue_identifier, session_id)
    else
      buffered_json_argv(settings, workspace, prompt, issue_identifier, session_id)
    end
  end

  defp planning_jsonrpc_argv(workspace, issue_identifier, session_id) do
    [
      "exec",
      "--cwd",
      workspace,
      "--input-format",
      "stream-jsonrpc",
      "--output-format",
      "stream-jsonrpc"
    ]
    |> append_common_droid_flags(issue_identifier, session_id)
  end

  defp buffered_json_argv(settings, workspace, prompt, issue_identifier, session_id) do
    base =
      [
        "exec",
        "--cwd",
        workspace,
        "--output-format",
        "json",
        "--auto",
        settings.auto,
        "--model",
        settings.model
      ]

    base
    |> maybe_append_flag(settings.mission, "--mission")
    |> maybe_append_model(settings.mission, "--worker-model", settings.worker_model)
    |> maybe_append_model(settings.mission, "--validator-model", settings.validator_model)
    |> append_common_droid_flags(issue_identifier, session_id)
    |> append_prompt(prompt)
  end

  defp append_common_droid_flags(argv, issue_identifier, session_id) do
    argv
    |> Kernel.++(["--tag", "symphony"])
    |> Kernel.++(["--tag", "issue:#{issue_identifier}"])
    |> Kernel.++(["--log-group-id", "symphony-#{session_id}"])
  end

  defp initialize_session_message(settings, workspace, issue) do
    issue_identifier = issue_identifier(issue)

    jsonrpc_request_frame(
      @jsonrpc_initialize_id,
      "droid.initialize_session",
      %{
        "machineId" => "symphony-orchestrator",
        "cwd" => workspace,
        "modelId" => settings.model,
        "reasoningEffort" => @planning_spec_reasoning_effort,
        "interactionMode" => "spec",
        "autonomyLevel" => @planning_autonomy_level,
        "specModeModelId" => planning_spec_model(settings),
        "specModeReasoningEffort" => @planning_spec_reasoning_effort,
        "title" => "#{issue_identifier}: #{issue_title(issue)}",
        "tags" => [
          %{"name" => "symphony"},
          %{"name" => "issue:#{issue_identifier}"}
        ]
      }
    )
  end

  defp load_session_message(session_id) do
    jsonrpc_request_frame(
      @jsonrpc_load_session_id,
      "droid.load_session",
      %{
        "sessionId" => session_id,
        "loadAllMessages" => false
      }
    )
  end

  defp add_user_message_message(prompt) do
    jsonrpc_request_frame(
      @jsonrpc_add_user_message_id,
      "droid.add_user_message",
      %{
        "text" => prompt,
        "userMessageSource" => "cli_exec"
      }
    )
  end

  defp close_session_message do
    jsonrpc_request_frame(@jsonrpc_close_session_id, "droid.close_session", %{"reason" => "other"})
  end

  defp send_jsonrpc_response(port, id, result) do
    send_jsonrpc_message(port, jsonrpc_response_frame(id, result))
  end

  defp jsonrpc_request_frame(id, method, params) do
    wrap_jsonrpc_envelope("request", %{
      "jsonrpc" => "2.0",
      "id" => id,
      "method" => method,
      "params" => params
    })
  end

  defp jsonrpc_response_frame(id, result) do
    wrap_jsonrpc_envelope("response", %{
      "jsonrpc" => "2.0",
      "id" => id,
      "result" => result
    })
  end

  defp wrap_jsonrpc_envelope(type, frame) do
    Map.merge(frame, %{
      "type" => type,
      "factoryApiVersion" => @factory_api_version,
      "factoryProtocolVersion" => @factory_protocol_version
    })
  end

  defp send_jsonrpc_message(port, message) when is_port(port) and is_map(message) do
    line = Jason.encode!(message) <> "\n"

    if Port.command(port, line) do
      :ok
    else
      {:error, :droid_jsonrpc_port_closed}
    end
  rescue
    ArgumentError -> {:error, :droid_jsonrpc_port_closed}
  end

  defp planning_parked_resume(issue, prompt) do
    [issue_description(issue), prompt]
    |> Enum.reject(&is_nil/1)
    |> Enum.find_value(&extract_parked_resume/1)
  end

  defp extract_parked_resume(text) when is_binary(text) do
    with json when is_binary(json) <- parked_resume_json(text),
         payload when is_map(payload) <- decode_parked_resume_payload(json),
         normalized when is_map(normalized) <- normalize_parked_resume(payload) do
      normalized
    else
      _ -> nil
    end
  end

  defp extract_parked_resume(_text), do: nil

  defp parked_resume_json(text) do
    html_pattern = ~r/<!--\s*symphony:droid-parked-resume\s*(.*?)\s*-->/s
    fence_pattern = ~r/```symphony-droid-parked-resume\s*(.*?)\s*```/s
    line_pattern = ~r/symphony:droid-parked-resume\s+(\{.*\})/

    [html_pattern, fence_pattern, line_pattern]
    |> Enum.find_value(fn pattern ->
      case Regex.run(pattern, text) do
        [_match, json] -> String.trim(json)
        _no_match -> nil
      end
    end)
  end

  defp decode_parked_resume_payload(json) do
    case Jason.decode(json) do
      {:ok, payload} when is_map(payload) ->
        payload

      _ ->
        fallback_parked_resume_payload(json)
    end
  end

  defp fallback_parked_resume_payload(json) do
    with [_, session_id] <- Regex.run(~r/"session_id"\s*:\s*"([^"]+)"/, json),
         [_, answer_json] <- Regex.run(~r/"answer"\s*:\s*"((?:\\.|[^"])*)"\s*}\s*$/s, json),
         {:ok, %{"answer" => answer}} <- Jason.decode(~s({"answer":"#{answer_json}"})) do
      kind =
        case Regex.run(~r/"kind"\s*:\s*"([^"]+)"/, json) do
          [_, value] -> value
          _ -> "ask_user"
        end

      %{"kind" => kind, "session_id" => session_id, "answer" => answer}
    else
      _ -> nil
    end
  end

  defp normalize_parked_resume(payload) when is_map(payload) do
    session_id = first_string(payload, ["session_id", "sessionId", "droid_session_id", "droidSessionId"])
    kind = first_string(payload, ["kind"]) || "ask_user"
    decision = plan_approval_resume_decision_from_payload(payload)

    answer =
      first_string(payload, ["answer", "reply", "message", "text"]) ||
        plan_approval_default_answer(kind, decision)

    if is_binary(session_id) and is_binary(answer) do
      payload
      |> Map.put("kind", kind)
      |> Map.put("session_id", session_id)
      |> Map.put("answer", answer)
      |> maybe_put("decision", decision && Atom.to_string(decision))
    end
  end

  defp normalize_parked_resume(_payload), do: nil

  defp parked_resume_session_id(%{"session_id" => session_id}) when is_binary(session_id), do: session_id
  defp parked_resume_session_id(_resume), do: nil

  defp plan_approval_resume_decision(%{"kind" => "plan_approval"} = resume) do
    plan_approval_resume_decision_from_payload(resume) ||
      resume |> first_string(["answer", "reply", "message", "text"]) |> plan_approval_resume_decision_from_text()
  end

  defp plan_approval_resume_decision(_resume), do: nil

  defp plan_approval_resume_decision_from_payload(payload) when is_map(payload) do
    payload
    |> first_string(["decision", "selected_option", "selectedOption", "choice", "answer"])
    |> plan_approval_resume_decision_from_text()
  end

  defp plan_approval_resume_decision_from_payload(_payload), do: nil

  defp plan_approval_resume_decision_from_text(text) when is_binary(text) do
    normalized =
      text
      |> String.trim()
      |> String.downcase()
      |> String.replace(~r/[_-]+/, " ")

    cond do
      normalized =~ ~r/\b(accept|accepted|approve|approved|yes)\b/ -> :accept
      normalized =~ ~r/\b(request changes|changes|change|revise|refine|reject|rejected)\b/ -> :changes
      true -> nil
    end
  end

  defp plan_approval_resume_decision_from_text(_text), do: nil

  defp plan_approval_default_answer("plan_approval", :accept), do: @plan_approval_accept_text
  defp plan_approval_default_answer(_kind, _decision), do: nil

  defp permission_resume_decision(%{"kind" => "permission_escalation"} = resume) do
    resume
    |> first_string(["decision", "selected_option", "selectedOption", "choice", "answer"])
    |> permission_resume_decision_from_text()
  end

  defp permission_resume_decision(_resume), do: nil

  defp permission_resume_decision_from_text(text) when is_binary(text) do
    normalized =
      text
      |> String.trim()
      |> String.downcase()

    cond do
      normalized =~ ~r/\b(approve|approved|allow|allowed|proceed|yes|accept)\b/ -> :approve_once
      normalized =~ ~r/\b(deny|denied|reject|rejected|cancel|no)\b/ -> :deny
      true -> nil
    end
  end

  defp permission_resume_decision_from_text(_text), do: nil

  defp ask_user_parked_result(params, state) when is_map(params) do
    with {:ok, session_id} <- parked_session_id(state) do
      question = ask_user_question(params)
      options = ask_user_options(params)

      {:ok,
       parked_phase_result(%{
         "kind" => "ask_user",
         "session_id" => session_id,
         "summary" => "Planning paused for human input",
         "question" => question,
         "options" => options,
         "ask_user" => %{
           "tool_call_id" => first_string(params, ["toolCallId", "tool_call_id"]),
           "questions" => Map.get(params, "questions") || []
         }
       })}
    end
  end

  defp ask_user_parked_result(_params, state) do
    with {:ok, session_id} <- parked_session_id(state) do
      {:ok,
       parked_phase_result(%{
         "kind" => "ask_user",
         "session_id" => session_id,
         "summary" => "Planning paused for human input",
         "question" => "Droid requested operator input.",
         "options" => []
       })}
    end
  end

  defp permission_parked_result(payload, state) do
    cond do
      exit_spec_mode_permission?(payload) ->
        plan_approval_parked_result(payload, state)

      true ->
        permission_escalation_parked_result(payload, state)
    end
  end

  defp plan_approval_parked_result(payload, state) do
    with {:ok, session_id} <- parked_session_id(state),
         %{"title" => title, "plan" => plan, "summary" => summary} <- exit_spec_mode_structured_output(payload) do
      {:ok,
       parked_phase_result(%{
         "kind" => "plan_approval",
         "session_id" => session_id,
         "summary" => summary,
         "title" => title,
         "plan" => plan,
         "workpad" => plan,
         "question" => "Review the Planning spec \"#{title}\". Accept it as-is or request changes.",
         "options" => ["Accept", "Request changes"],
         "plan_approval" => %{
           "title" => title,
           "plan" => plan
         }
       })}
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, :droid_jsonrpc_missing_plan_for_approval}
    end
  end

  defp permission_escalation_parked_result(payload, state) do
    with {:ok, session_id} <- parked_session_id(state) do
      tool_names = permission_tool_names(payload)
      commands = permission_commands(payload)
      question = permission_escalation_question(tool_names, commands)

      {:ok,
       parked_phase_result(%{
         "kind" => "permission_escalation",
         "session_id" => session_id,
         "summary" => "Planning paused for a human permission decision",
         "question" => question,
         "options" => ["Approve once", "Deny"],
         "permission" => %{
           "tool_names" => tool_names,
           "commands" => commands
         }
       })}
    end
  end

  defp parked_session_id(%{session_id: session_id}) when is_binary(session_id) and session_id != "" do
    {:ok, session_id}
  end

  defp parked_session_id(_state), do: {:error, :droid_jsonrpc_missing_session_id_for_park}

  defp parked_phase_result(attrs) when is_map(attrs) do
    session_id = Map.fetch!(attrs, "session_id")
    kind = Map.fetch!(attrs, "kind")

    %{
      "phase" => "planning",
      "outcome" => "needs_input",
      "contract" => @parked_result_contract,
      "kind" => kind,
      "summary" => Map.fetch!(attrs, "summary"),
      "question" => Map.fetch!(attrs, "question"),
      "options" => Map.get(attrs, "options", []),
      "session_id" => session_id,
      "droid_session_id" => session_id,
      "resume" => %{
        "marker" => @parked_resume_marker,
        "required_fields" => ["kind", "session_id", "answer"]
      }
    }
    |> Map.merge(Map.drop(attrs, ["kind", "session_id", "summary", "question", "options"]))
  end

  defp ask_user_question(params) do
    question = ask_user_primary_question(params)

    first_string(question || %{}, ["question", "prompt"]) ||
      first_string(params, ["question", "prompt"]) ||
      "Droid requested operator input."
  end

  defp ask_user_options(params) do
    question = ask_user_primary_question(params) || %{}

    (Map.get(question, "options") || Map.get(params, "options") || [])
    |> List.wrap()
    |> Enum.map(&option_label/1)
    |> Enum.reject(&is_nil/1)
    |> Enum.uniq()
  end

  defp ask_user_primary_question(%{"questions" => [question | _rest]}) when is_map(question), do: question
  defp ask_user_primary_question(_params), do: nil

  defp option_label(option) when is_binary(option) do
    option
    |> String.replace(~r/\s+/, " ")
    |> String.trim()
    |> case do
      "" -> nil
      label -> label
    end
  end

  defp option_label(option) when is_map(option) do
    option
    |> first_string(["label", "text", "value", "id", "name"])
    |> option_label()
  end

  defp option_label(_option), do: nil

  defp permission_escalation_question(tool_names, commands) do
    tool_text =
      case tool_names do
        [] -> "an action"
        names -> Enum.join(names, ", ")
      end

    command_text =
      case commands do
        [] -> ""
        values -> " Requested command: #{Enum.join(values, "; ")}."
      end

    "Droid requested beyond-high permission for #{tool_text}.#{command_text} Approve once or deny?"
  end

  defp request_permission_decision(payload, state) do
    proceed_option = permission_proceed_once_option(payload)
    exit_spec_mode? = planning_spec_state?(state) and exit_spec_mode_structured_output(payload) != nil
    human_plan_approval? = exit_spec_mode? and planning_plan_approval_human?(state)
    plan_approval_decision = Map.get(state, :plan_approval_resume_decision)
    routine? = low_or_medium_permission_request?(payload)
    human_permission_decision = Map.get(state, :permission_resume_decision)

    selected_option =
      cond do
        human_plan_approval? and plan_approval_decision != :accept -> "cancel"
        human_plan_approval? and plan_approval_decision == :accept and is_binary(proceed_option) -> proceed_option
        exit_spec_mode? and is_binary(proceed_option) -> proceed_option
        routine? and is_binary(proceed_option) -> proceed_option
        human_permission_decision == :approve_once and is_binary(proceed_option) -> proceed_option
        true -> "cancel"
      end

    cond do
      human_plan_approval? and plan_approval_decision != :accept ->
        %{
          selected_option: selected_option,
          comment: "Planning spec requires human approval in Linear.",
          event: :permission_parked_for_human,
          reason: :exit_spec_mode_plan_approval_required
        }

      selected_option == "cancel" and human_permission_decision == :deny ->
        %{
          selected_option: selected_option,
          comment: @permission_human_denied_comment,
          event: :permission_human_denied,
          reason: :human_denied_beyond_high,
          consume_permission_resume_decision: true
        }

      selected_option == "cancel" ->
        %{
          selected_option: selected_option,
          comment: @permission_never_comment,
          event: :permission_auto_denied,
          reason: permission_denial_reason(payload, state, routine?)
        }

      human_plan_approval? and plan_approval_decision == :accept ->
        %{
          selected_option: selected_option,
          comment: @permission_exit_spec_mode_human_approved_comment,
          event: :permission_human_approved,
          reason: :exit_spec_mode_human_approved,
          consume_plan_approval_resume_decision: true
        }

      exit_spec_mode? ->
        %{
          selected_option: selected_option,
          comment: @permission_exit_spec_mode_comment,
          event: :permission_auto_proceeded,
          reason: :exit_spec_mode_approved
        }

      human_permission_decision == :approve_once ->
        %{
          selected_option: selected_option,
          comment: @permission_human_approved_comment,
          event: :permission_human_approved,
          reason: :human_approved_beyond_high,
          consume_permission_resume_decision: true
        }

      true ->
        %{
          selected_option: selected_option,
          comment: @permission_routine_comment,
          event: :permission_auto_proceeded,
          reason: :low_or_medium_impact
        }
    end
  end

  defp permission_should_park?(%{selected_option: "cancel", reason: :beyond_high_or_unknown}, state) do
    planning_spec_state?(state) and is_nil(Map.get(state, :permission_resume_decision))
  end

  defp permission_should_park?(%{selected_option: "cancel", reason: :exit_spec_mode_plan_approval_required}, state) do
    planning_spec_state?(state)
  end

  defp permission_should_park?(_decision, _state), do: false

  defp maybe_consume_permission_resume_decision(state, %{consume_permission_resume_decision: true}) do
    Map.put(state, :permission_resume_decision, nil)
  end

  defp maybe_consume_permission_resume_decision(state, _decision), do: state

  defp maybe_consume_plan_approval_resume_decision(state, %{consume_plan_approval_resume_decision: true}) do
    Map.put(state, :plan_approval_resume_decision, nil)
  end

  defp maybe_consume_plan_approval_resume_decision(state, _decision), do: state

  defp permission_denial_reason(payload, state, routine?) do
    cond do
      planning_spec_state?(state) and exit_spec_mode_permission?(payload) ->
        :exit_spec_mode_missing_plan_or_proceed_option

      routine? ->
        :routine_permission_without_proceed_option

      true ->
        :beyond_high_or_unknown
    end
  end

  defp planning_spec_state?(%{planning_spec_path: true}), do: true
  defp planning_spec_state?(_state), do: false

  defp maybe_put_exitspecmode_structured_output(state, payload, %{reason: reason})
       when reason in [:exit_spec_mode_approved, :exit_spec_mode_human_approved] do
    case exit_spec_mode_structured_output(payload) do
      output when is_map(output) -> %{state | structured_output: output}
      nil -> state
    end
  end

  defp maybe_put_exitspecmode_structured_output(state, _payload, _decision), do: state

  defp exit_spec_mode_structured_output(payload) do
    with input when is_map(input) <- exit_spec_mode_input(payload),
         title when is_binary(title) <- first_string(input, ["title"]),
         plan when is_binary(plan) <- first_string(input, ["plan"]) do
      %{
        "title" => title,
        "plan" => plan,
        "summary" => title
      }
    else
      _ -> nil
    end
  end

  defp exit_spec_mode_input(payload) do
    with tool_use when is_map(tool_use) <- exit_spec_mode_tool_use(payload),
         tool_use_payload when is_map(tool_use_payload) <- permission_tool_use_payload(tool_use),
         input when is_map(input) <- Map.get(tool_use_payload, "input") || Map.get(tool_use_payload, :input) do
      input
    else
      _ -> nil
    end
  end

  defp exit_spec_mode_permission?(payload), do: exit_spec_mode_tool_use(payload) != nil

  defp exit_spec_mode_tool_use(payload) do
    payload
    |> permission_tool_uses()
    |> Enum.find(&(permission_tool_name(&1) == "ExitSpecMode"))
  end

  defp permission_tool_use_payload(%{"toolUse" => tool_use}) when is_map(tool_use), do: tool_use
  defp permission_tool_use_payload(%{"tool_use" => tool_use}) when is_map(tool_use), do: tool_use
  defp permission_tool_use_payload(%{toolUse: tool_use}) when is_map(tool_use), do: tool_use
  defp permission_tool_use_payload(%{tool_use: tool_use}) when is_map(tool_use), do: tool_use
  defp permission_tool_use_payload(tool_use) when is_map(tool_use), do: tool_use

  defp log_permission_decision(%{selected_option: "cancel", reason: reason}, payload, metadata) do
    Logger.warning(
      "Droid JSON-RPC request_permission auto-denied for issue_identifier=#{Map.get(metadata, :issue_identifier)} reason=#{inspect(reason)} tool_names=#{inspect(permission_tool_names(payload))}"
    )
  end

  defp log_permission_decision(%{selected_option: selected_option, reason: reason}, payload, metadata) do
    Logger.info(
      "Droid JSON-RPC request_permission auto-answered for issue_identifier=#{Map.get(metadata, :issue_identifier)} selected_option=#{selected_option} reason=#{inspect(reason)} tool_names=#{inspect(permission_tool_names(payload))}"
    )
  end

  defp permission_proceed_once_option(payload) do
    payload
    |> permission_option_values()
    |> Enum.find(&(&1 == "proceed_once"))
  end

  defp permission_option_values(payload) do
    payload
    |> permission_params()
    |> Map.get("options", [])
    |> case do
      options when is_list(options) -> options
      _options -> []
    end
    |> Enum.map(&first_string(&1, ["id", "value"]))
    |> Enum.reject(&is_nil/1)
  end

  defp low_or_medium_permission_request?(payload) do
    tool_uses = permission_tool_uses(payload)
    tool_uses != [] and Enum.all?(tool_uses, &low_or_medium_tool_use?/1)
  end

  defp low_or_medium_tool_use?(tool_use) when is_map(tool_use) do
    case permission_impact_level(tool_use) do
      level when level in ["low", "medium"] -> true
      level when level in ["high", "critical", "danger", "dangerous", "destructive"] -> false
      _level -> routine_tool_use?(tool_use)
    end
  end

  defp low_or_medium_tool_use?(_tool_use), do: false

  defp routine_tool_use?(tool_use) do
    confirmation_type = permission_confirmation_type(tool_use)
    tool_name = permission_tool_name(tool_use)
    command = permission_command(tool_use)

    cond do
      confirmation_type in ["filesystem-read", "filesystem_read", "read", "textFile/read", "fs_read_text_file"] ->
        true

      confirmation_type == "mcp_tool" ->
        read_only_tool_name?(tool_name)

      confirmation_type == "exec" ->
        read_only_exec_command?(command)

      read_only_tool_name?(tool_name) ->
        true

      true ->
        false
    end
  end

  defp permission_params(%{"params" => params}) when is_map(params), do: params
  defp permission_params(_payload), do: %{}

  defp permission_tool_uses(payload) do
    params = permission_params(payload)

    case Map.get(params, "toolUses") || Map.get(params, "tool_uses") do
      tool_uses when is_list(tool_uses) -> tool_uses
      _tool_uses -> []
    end
  end

  defp permission_tool_names(payload) do
    payload
    |> permission_tool_uses()
    |> Enum.map(&permission_tool_name/1)
    |> Enum.reject(&is_nil/1)
    |> Enum.uniq()
  end

  defp permission_commands(payload) do
    payload
    |> permission_tool_uses()
    |> Enum.map(&permission_command/1)
    |> Enum.reject(&is_nil/1)
    |> Enum.uniq()
  end

  defp permission_impact_level(tool_use) do
    case first_nested_string(tool_use, ["impactLevel", "impact_level", "riskLevel", "risk_level", "level"]) do
      level when is_binary(level) -> String.downcase(level)
      _level -> nil
    end
  end

  defp permission_confirmation_type(tool_use) do
    tool_use
    |> first_nested_string(["confirmationType", "confirmation_type"])
    |> downcase_string()
  end

  defp permission_tool_name(tool_use) do
    first_nested_string(tool_use, ["toolName", "tool_name", "name"])
  end

  defp permission_command(tool_use) do
    first_nested_string(tool_use, ["fullCommand", "full_command", "command"])
  end

  defp read_only_tool_name?(nil), do: false

  defp read_only_tool_name?(tool_name) when is_binary(tool_name) do
    normalized = String.downcase(tool_name)
    Regex.match?(~r/(^|[_\-.])(get|list|read|search|find|fetch|view|lookup)([_\-.]|$)/, normalized)
  end

  defp read_only_tool_name?(_tool_name), do: false

  defp read_only_exec_command?(nil), do: false

  defp read_only_exec_command?(command) when is_binary(command) do
    normalized =
      command
      |> String.trim()
      |> String.downcase()

    read_only_prefixes = [
      "cat ",
      "date",
      "find ",
      "git branch",
      "git diff",
      "git log",
      "git ls-files",
      "git rev-parse",
      "git show",
      "git status",
      "grep ",
      "head ",
      "jq ",
      "ls",
      "pwd",
      "rg ",
      "sed -n",
      "tail ",
      "wc ",
      "whoami"
    ]

    destructive_fragments = [
      " >",
      ">>",
      " -delete",
      " -exec",
      " chmod ",
      " chown ",
      " cp ",
      " curl ",
      " git checkout",
      " git clean",
      " git reset",
      " kill ",
      " mv ",
      " rm ",
      " sudo ",
      " wget "
    ]

    String.length(normalized) > 0 and
      Enum.any?(read_only_prefixes, &String.starts_with?(normalized, &1)) and
      not Enum.any?(destructive_fragments, &String.contains?(normalized, &1))
  end

  defp read_only_exec_command?(_command), do: false

  defp first_nested_string(term, keys) when is_map(term) do
    direct = first_string(term, keys)

    if is_binary(direct) do
      direct
    else
      term
      |> Map.values()
      |> Enum.find_value(&first_nested_string(&1, keys))
    end
  end

  defp first_nested_string(term, keys) when is_list(term) do
    Enum.find_value(term, &first_nested_string(&1, keys))
  end

  defp first_nested_string(_term, _keys), do: nil

  defp downcase_string(value) when is_binary(value), do: String.downcase(value)
  defp downcase_string(_value), do: nil

  defp jsonrpc_session_id(result) when is_map(result) do
    first_string(result, ["sessionId", "session_id", "id"])
  end

  defp jsonrpc_session_id(_result), do: nil

  defp maybe_put_jsonrpc_session_id(state, nil), do: state
  defp maybe_put_jsonrpc_session_id(state, session_id), do: %{state | session_id: session_id}

  defp maybe_append_jsonrpc_text(state, "assistant_text_delta", %{"textDelta" => text_delta})
       when is_binary(text_delta) do
    %{state | text_chunks: state.text_chunks ++ [text_delta]}
  end

  defp maybe_append_jsonrpc_text(state, _type, _notification), do: state

  defp maybe_put_jsonrpc_structured_output(state, "structured_output", %{"structuredOutput" => output})
       when is_map(output) do
    %{state | structured_output: output}
  end

  defp maybe_put_jsonrpc_structured_output(state, _type, _notification), do: state

  defp maybe_put_jsonrpc_usage(state, "agent_turn_completed", notification) do
    usage =
      Map.get(notification, "tokenUsage") ||
        Map.get(notification, "cumulativeTokenUsage") ||
        state.usage

    if is_map(usage), do: %{state | usage: usage}, else: state
  end

  defp maybe_put_jsonrpc_usage(state, "session_token_usage_changed", notification) do
    usage =
      Map.get(notification, "tokenUsage") ||
        Map.get(notification, "inclusiveTokenUsage") ||
        state.usage

    if is_map(usage), do: %{state | usage: usage}, else: state
  end

  defp maybe_put_jsonrpc_usage(state, _type, _notification), do: state

  defp maybe_update_jsonrpc_idle_guard(state, type, notification) do
    cond do
      jsonrpc_idle_notification?(type, notification) ->
        maybe_start_jsonrpc_idle_guard(state, :droid_idle)

      jsonrpc_progress_notification?(type, notification) ->
        mark_jsonrpc_progress(state)

      true ->
        state
    end
  end

  defp jsonrpc_idle_notification?("droid_working_state_changed", %{"newState" => "idle"}), do: true
  defp jsonrpc_idle_notification?("droid_working_state_changed", %{"new_state" => "idle"}), do: true
  defp jsonrpc_idle_notification?(_type, _notification), do: false

  defp jsonrpc_progress_notification?(type, notification) do
    type in [
      "assistant_text_delta",
      "assistant_text_complete",
      "thinking_text_delta",
      "thinking_text_complete",
      "structured_output",
      "tool_progress_update",
      "create_message"
    ] or jsonrpc_active_working_state?(type, notification)
  end

  defp jsonrpc_active_working_state?("droid_working_state_changed", %{"newState" => state}) do
    state in ["thinking", "streaming_assistant_message", "executing_tool", "compacting_conversation"]
  end

  defp jsonrpc_active_working_state?("droid_working_state_changed", %{"new_state" => state}) do
    state in ["thinking", "streaming_assistant_message", "executing_tool", "compacting_conversation"]
  end

  defp jsonrpc_active_working_state?(_type, _notification), do: false

  defp mark_jsonrpc_progress(state) do
    clear_jsonrpc_idle_guard(state)
  end

  defp maybe_start_jsonrpc_idle_guard(%{idle_guard_started_at_ms: started_at_ms} = state, _reason)
       when is_integer(started_at_ms) do
    state
  end

  defp maybe_start_jsonrpc_idle_guard(state, reason) do
    state
    |> Map.put(:idle_guard_started_at_ms, System.monotonic_time(:millisecond))
    |> Map.put(:idle_guard_reason, reason)
  end

  defp clear_jsonrpc_idle_guard(state) do
    state
    |> Map.put(:idle_guard_started_at_ms, nil)
    |> Map.put(:idle_guard_reason, nil)
  end

  defp jsonrpc_idle_guard_expired?(%{idle_guard_started_at_ms: started_at_ms} = state, settings, _duration_ms)
       when is_integer(started_at_ms) do
    guard_elapsed_ms = System.monotonic_time(:millisecond) - started_at_ms

    if guard_elapsed_ms >= jsonrpc_idle_guard_budget_ms(settings) do
      {:expired, state.idle_guard_reason || :idle, guard_elapsed_ms}
    else
      :ok
    end
  end

  defp jsonrpc_idle_guard_expired?(_state, _settings, _duration_ms), do: :ok

  defp jsonrpc_idle_guard_budget_ms(settings) do
    settings.stall_timeout_ms
    |> positive_integer_or(@jsonrpc_idle_guard_max_ms)
    |> min(@jsonrpc_idle_guard_max_ms)
    |> max(@jsonrpc_idle_guard_min_ms)
  end

  defp ensure_jsonrpc_close_sent(_port, %{close_sent?: true} = state), do: state

  defp ensure_jsonrpc_close_sent(port, state) do
    case send_jsonrpc_message(port, close_session_message()) do
      :ok -> %{state | close_sent?: true}
      {:error, _reason} -> state
    end
  end

  defp jsonrpc_turn_completed?("agent_turn_completed"), do: true
  defp jsonrpc_turn_completed?(_type), do: false

  defp jsonrpc_completed_payload(state) do
    summary = jsonrpc_summary(state)

    %{
      "session_id" => state.session_id,
      "model_id" => state.model_id,
      "status" => "completed",
      "summary" => summary,
      "usage" => state.usage,
      "result" => jsonrpc_result(state, summary)
    }
  end

  defp jsonrpc_result(%{structured_output: structured_output}, _summary)
       when is_map(structured_output) and map_size(structured_output) > 0 do
    structured_output
  end

  defp jsonrpc_result(_state, summary), do: %{"summary" => summary}

  defp jsonrpc_summary(%{text_chunks: text_chunks, structured_output: structured_output}) do
    text_summary =
      text_chunks
      |> Enum.join("")
      |> String.trim()

    cond do
      text_summary != "" ->
        text_summary

      is_map(structured_output) ->
        first_string(structured_output, ["summary", "message", "text", "output"]) || "Droid phase completed"

      true ->
        "Droid phase completed"
    end
  end

  defp planning_spec_model(%{spec_model: spec_model, model: model}) when is_binary(spec_model) do
    case String.trim(spec_model) do
      "" -> model
      trimmed -> trimmed
    end
  end

  defp planning_spec_model(%{model: model}), do: model
  defp planning_spec_model(_settings), do: nil

  defp planning_plan_approval_mode(%{plan_approval: mode}) when is_binary(mode) do
    case String.downcase(String.trim(mode)) do
      "human" -> "human"
      _ -> "auto"
    end
  end

  defp planning_plan_approval_mode(_settings), do: "auto"

  defp planning_plan_approval_human?(%{plan_approval: "human"}), do: true
  defp planning_plan_approval_human?(_state), do: false

  defp planning_state?("Planning"), do: true
  defp planning_state?(_state), do: false

  defp issue_state(%{state: state}) when is_binary(state), do: state
  defp issue_state(%{"state" => state}) when is_binary(state), do: state
  defp issue_state(_issue), do: nil

  defp issue_title(%{title: title}) when is_binary(title), do: title
  defp issue_title(%{"title" => title}) when is_binary(title), do: title
  defp issue_title(_issue), do: "Planning"

  defp issue_description(%{description: description}) when is_binary(description), do: description
  defp issue_description(%{"description" => description}) when is_binary(description), do: description
  defp issue_description(_issue), do: nil

  defp append_prompt(argv, :redacted_prompt), do: argv ++ ["[prompt redacted]"]
  defp append_prompt(argv, prompt) when is_binary(prompt), do: argv ++ [prompt]

  defp maybe_append_flag(argv, true, flag), do: argv ++ [flag]
  defp maybe_append_flag(argv, _condition, _flag), do: argv

  defp maybe_append_model(argv, true, flag, model) when is_binary(model), do: argv ++ [flag, model]
  defp maybe_append_model(argv, _condition, _flag, _model), do: argv

  defp launch_script(workspace, settings, argv, log_path, issue, session_id) do
    droid_command =
      [settings.command | argv]
      |> Enum.map_join(" ", &shell_escape/1)

    [
      "set -o pipefail",
      "cd #{shell_escape(workspace)}",
      "mkdir -p #{shell_escape(Path.dirname(log_path))}",
      "{",
      "  droid_pid_file=#{shell_escape(droid_pid_path(log_path))}",
      "  droid_pid=''",
      "  droid_tree_pids() {",
      "    root_pid=\"$1\"",
      "    case \"$root_pid\" in ''|*[!0-9]*) return 0 ;; esac",
      "    if command -v pgrep >/dev/null 2>&1; then",
      "      pgrep -P \"$root_pid\" -f . 2>/dev/null | while IFS= read -r child_pid; do",
      "        droid_tree_pids \"$child_pid\"",
      "      done",
      "    fi",
      "    printf '%s\\n' \"$root_pid\"",
      "  }",
      "  cleanup_droid_tree() {",
      "    if [ -n \"${droid_pid:-}\" ]; then",
      "      droid_tree_pids \"$droid_pid\" | awk '!seen[$0]++' | while IFS= read -r pid; do",
      "        kill -TERM \"$pid\" 2>/dev/null || true",
      "      done",
      "      sleep 0.05",
      "      droid_tree_pids \"$droid_pid\" | awk '!seen[$0]++' | while IFS= read -r pid; do",
      "        if kill -0 \"$pid\" 2>/dev/null; then",
      "          kill -KILL \"$pid\" 2>/dev/null || true",
      "        fi",
      "      done",
      "    fi",
      "    rm -f \"$droid_pid_file\"",
      "  }",
      "  trap cleanup_droid_tree EXIT HUP INT TERM",
      "  if [ -f .symphony-worker-env ]; then",
      "    set -a",
      "    . ./.symphony-worker-env || exit $?",
      "    set +a",
      "  fi",
      "  export SYMPHONY_ISSUE_ID=#{shell_escape(issue_id_for_env(issue))}",
      "  export SYMPHONY_ISSUE_IDENTIFIER=#{shell_escape(issue_identifier(issue))}",
      "  export SYMPHONY_RUN_ID=#{shell_escape(session_id)}",
      "  export SYMPHONY_RUNTIME_ADAPTER=droid",
      "  printf '%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' #{@identity_marker |> shell_escape()} \"$(whoami)\" \"${HOME:-}\" \"$(pwd -P)\" \"${PATH:-}\" \"${GP_INSTANCE:-}\" \"${SYMPHONY_ISSUE_IDENTIFIER:-}\" \"${SYMPHONY_RUN_ID:-}\" \"$(command -v droid 2>/dev/null || true)\" \"$(ps -o user= -p $$ 2>/dev/null | tr -d '[:space:]')\"",
      "  printf '%s\\t%s\\n' #{@branch_marker |> shell_escape()} \"$(git branch --show-current 2>/dev/null || true)\"",
      "  if ! command -v droid >/dev/null 2>&1; then",
      "    echo 'Droid executable not found on PATH' >&2",
      "    exit 127",
      "  fi",
      "  #{droid_command} <&0 &",
      "  droid_pid=$!",
      "  printf '%s\\n%s\\n' \"$droid_pid\" #{shell_escape(session_id)} > \"$droid_pid_file\"",
      "  wait \"$droid_pid\"",
      "  status=$?",
      "  droid_pid=''",
      "  rm -f \"$droid_pid_file\"",
      "  printf '%s\\t%s\\n' #{@exit_marker |> shell_escape()} \"$status\"",
      "  exit \"$status\"",
      "} 2>&1 | tee #{shell_escape(log_path)}",
      "exit ${PIPESTATUS[0]}"
    ]
    |> Enum.join("\n")
  end

  defp normalize_droid_output(output, metadata) do
    output
    |> strip_marker_lines()
    |> decode_droid_json()
    |> case do
      {:ok, payload, raw} -> {:ok, normalized_payload(payload, raw, metadata)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp decode_droid_json(cleaned_output) do
    trimmed = String.trim(cleaned_output)

    if trimmed == "" do
      {:error, {:droid_invalid_json, :empty_output}}
    else
      case Jason.decode(trimmed) do
        {:ok, payload} ->
          {:ok, payload, trimmed}

        {:error, direct_reason} ->
          decode_droid_json_line(trimmed, direct_reason)
      end
    end
  end

  defp decode_droid_json_line(output, direct_reason) do
    output
    |> String.split("\n", trim: true)
    |> Enum.map(&String.trim/1)
    |> Enum.filter(&(String.starts_with?(&1, "{") or String.starts_with?(&1, "[")))
    |> Enum.find_value(fn line ->
      case Jason.decode(line) do
        {:ok, payload} -> {:ok, payload, line}
        {:error, _reason} -> nil
      end
    end)
    |> case do
      nil -> {:error, {:droid_invalid_json, Exception.message(direct_reason)}}
      decoded -> decoded
    end
  end

  defp normalized_payload(payload, raw, metadata) do
    payload_map = payload_map(payload)
    model_id = first_string(payload_map, ["model_id", "modelId", "model"]) || metadata.model_id
    session_id = first_string(payload_map, ["session_id", "sessionId", "session", "id"]) || metadata.session_id
    summary = payload_summary(payload_map)
    status = first_string(payload_map, ["status", "state"]) || "completed"
    usage = payload_usage(payload_map)

    %{
      payload: payload_map,
      raw: raw,
      structured_output: payload_map,
      summary: summary,
      status: status,
      model_id: model_id,
      session_id: session_id,
      usage: usage
    }
  end

  defp payload_map(payload) when is_map(payload), do: payload
  defp payload_map(payload), do: %{"output" => payload}

  defp payload_summary(payload) when is_map(payload) do
    first_string(payload, ["summary", "message", "text", "output"]) ||
      result_summary(Map.get(payload, "result") || Map.get(payload, :result)) ||
      "Droid phase completed"
  end

  defp result_summary(%{"summary" => summary}) when is_binary(summary), do: summary
  defp result_summary(%{summary: summary}) when is_binary(summary), do: summary
  defp result_summary(result) when is_binary(result), do: result
  defp result_summary(_result), do: nil

  defp payload_usage(payload) when is_map(payload) do
    usage =
      Map.get(payload, "usage") ||
        Map.get(payload, :usage) ||
        Map.get(payload, "tokenUsage") ||
        Map.get(payload, :tokenUsage)

    if is_map(usage), do: usage, else: %{}
  end

  defp first_string(map, keys) when is_map(map) do
    Enum.find_value(keys, fn key ->
      value = Map.get(map, key) || Map.get(map, atom_key(key))

      if is_binary(value) and String.trim(value) != "" do
        value
      end
    end)
  end

  defp atom_key(key) when is_binary(key) do
    String.to_existing_atom(key)
  rescue
    ArgumentError -> key
  end

  defp atom_key(key), do: key

  defp strip_marker_lines(output) when is_binary(output) do
    output
    |> String.split("\n")
    |> Enum.reject(fn line ->
      String.starts_with?(line, @identity_marker <> "\t") or
        String.starts_with?(line, @branch_marker <> "\t") or
        String.starts_with?(line, @exit_marker <> "\t")
    end)
    |> Enum.join("\n")
  end

  defp parse_execution_identity(output) when is_binary(output) do
    output
    |> String.split("\n")
    |> Enum.find(&String.starts_with?(&1, @identity_marker <> "\t"))
    |> case do
      nil ->
        nil

      line ->
        case String.split(line, "\t", parts: 10) do
          [
            @identity_marker,
            whoami,
            home,
            pwd,
            path,
            gp_instance,
            issue_identifier,
            run_id,
            droid_path,
            process_owner
          ] ->
            %{
              whoami: whoami,
              home: home,
              pwd: pwd,
              path: path,
              gp_instance: blank_to_nil(gp_instance),
              issue_identifier: issue_identifier,
              run_id: run_id,
              droid_path: blank_to_nil(droid_path),
              process_owner: blank_to_nil(process_owner)
            }

          _ ->
            nil
        end
    end
  end

  defp parse_branch(output) when is_binary(output) do
    output
    |> String.split("\n")
    |> Enum.find_value(fn line ->
      case String.split(line, "\t", parts: 2) do
        [@branch_marker, branch] -> blank_to_nil(branch)
        _ -> nil
      end
    end)
  end

  defp parse_exit_code(output) when is_binary(output) do
    output
    |> String.split("\n")
    |> Enum.find_value(fn line ->
      case String.split(line, "\t", parts: 2) do
        [@exit_marker, code] ->
          parse_integer(code)

        _ ->
          nil
      end
    end)
  end

  defp parse_integer(value) when is_binary(value) do
    case Integer.parse(String.trim(value)) do
      {parsed, ""} -> parsed
      _ -> nil
    end
  end

  defp base_metadata(session, issue, session_id, attempt, settings, log_path, argv) do
    %{
      runtime_adapter: "droid",
      session_id: session_id,
      workspace_path: session.workspace,
      worker_host: session.worker_host,
      issue_identifier: issue_identifier(issue),
      issue_id: issue_id_for_env(issue),
      attempt: attempt,
      model_id: settings && settings.model,
      log_path: log_path,
      droid_command: settings && settings.command,
      droid_argv: argv
    }
  end

  defp emit_message(on_message, event, metadata, details) when is_function(on_message, 1) do
    message =
      metadata
      |> Enum.reject(fn {_key, value} -> is_nil(value) end)
      |> Map.new()
      |> Map.merge(details)
      |> Map.put(:event, event)
      |> Map.put(:timestamp, DateTime.utc_now())

    on_message.(message)
  end

  defp droid_session_id(%{identifier: identifier}) when is_binary(identifier) and identifier != "" do
    "droid-#{identifier}-#{System.unique_integer([:positive])}"
  end

  defp droid_session_id(%{id: issue_id}) when is_binary(issue_id) and issue_id != "" do
    "droid-#{issue_id}-#{System.unique_integer([:positive])}"
  end

  defp droid_session_id(_issue) do
    "droid-#{System.unique_integer([:positive])}"
  end

  defp droid_log_path(workspace, issue_identifier, session_id) do
    safe_issue = String.replace(issue_identifier || "issue", ~r/[^a-zA-Z0-9._-]/, "_")
    safe_session = String.replace(session_id, ~r/[^a-zA-Z0-9._-]/, "_")
    Path.join([workspace, ".symphony", "droid", "#{safe_issue}-#{safe_session}.log"])
  end

  defp droid_pid_path(log_path) when is_binary(log_path) do
    Path.rootname(log_path) <> ".pid"
  end

  defp bash_executable do
    case System.find_executable("bash") do
      nil -> {:error, :bash_not_found}
      executable -> {:ok, executable}
    end
  end

  defp stop_port(port, cleanup_context) when is_port(port) do
    cleanup_droid_tree(cleanup_context)

    pids = port |> port_os_pid() |> process_tree_pids()
    terminate_pids(pids, "TERM")

    case :erlang.port_info(port) do
      :undefined ->
        :ok

      _ ->
        try do
          Port.close(port)
          :ok
        rescue
          ArgumentError ->
            :ok
        end
    end

    Process.sleep(@termination_grace_ms)
    pids |> Enum.filter(&process_alive?/1) |> terminate_pids("KILL")
  end

  defp stop_cleanup_context(%{port: port} = cleanup_context) when is_port(port) do
    cleanup_context =
      cleanup_context
      |> Map.delete(:port)

    stop_port(port, cleanup_context)
  end

  defp stop_cleanup_context(%{} = cleanup_context), do: cleanup_droid_tree(cleanup_context)
  defp stop_cleanup_context(_cleanup_context), do: :ok

  defp cleanup_context_from_session(%{pid_path: pid_path, session_id: session_id} = session)
       when is_binary(pid_path) and is_binary(session_id) and session_id != "" do
    session
    |> base_cleanup_context(pid_path, session_id)
    |> maybe_put_cleanup_port(session)
  end

  defp cleanup_context_from_session(%{log_path: log_path, session_id: session_id} = session)
       when is_binary(log_path) and is_binary(session_id) and session_id != "" do
    session
    |> base_cleanup_context(droid_pid_path(log_path), session_id)
    |> maybe_put_cleanup_port(session)
  end

  defp cleanup_context_from_session(%{session_root_id: session_root_id})
       when is_binary(session_root_id) and session_root_id != "" do
    Process.get(active_cleanup_context_key(session_root_id))
  end

  defp cleanup_context_from_session(_session), do: nil

  defp base_cleanup_context(session, pid_path, session_id) do
    %{
      worker_host: cleanup_worker_host(session),
      pid_path: pid_path,
      session_id: session_id
    }
  end

  defp cleanup_worker_host(%{worker_host: worker_host}) when is_binary(worker_host) do
    case String.trim(worker_host) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp cleanup_worker_host(_session), do: nil

  defp maybe_put_cleanup_port(cleanup_context, %{port: port}) when is_port(port) do
    Map.put(cleanup_context, :port, port)
  end

  defp maybe_put_cleanup_port(cleanup_context, _session), do: cleanup_context

  defp track_active_cleanup_context(%{session_root_id: session_root_id}, cleanup_context)
       when is_binary(session_root_id) and session_root_id != "" and is_map(cleanup_context) do
    Process.put(active_cleanup_context_key(session_root_id), cleanup_context)
    :ok
  end

  defp track_active_cleanup_context(_session, _cleanup_context), do: :ok

  defp clear_active_cleanup_context(%{session_root_id: session_root_id})
       when is_binary(session_root_id) and session_root_id != "" do
    Process.delete(active_cleanup_context_key(session_root_id))
    :ok
  end

  defp clear_active_cleanup_context(_session), do: :ok

  defp active_cleanup_context_key(session_root_id), do: {__MODULE__, :active_cleanup_context, session_root_id}

  defp cleanup_droid_tree(%{worker_host: worker_host, pid_path: pid_path, session_id: session_id})
       when is_binary(worker_host) and is_binary(pid_path) and is_binary(session_id) do
    case SSH.run(worker_host, remote_cleanup_script(pid_path, session_id), stderr_to_stdout: true) do
      {:ok, {_output, _status}} -> :ok
      {:error, _reason} -> :ok
    end
  rescue
    _error -> :ok
  end

  defp cleanup_droid_tree(%{worker_host: nil, pid_path: pid_path, session_id: session_id})
       when is_binary(pid_path) and is_binary(session_id) do
    with {:ok, droid_pid} <- read_droid_pid_file(pid_path, session_id),
         true <- local_droid_pid_owned?(droid_pid, session_id) do
      pids = process_tree_pids(droid_pid)
      terminate_pids(pids, "TERM")
      Process.sleep(@termination_grace_ms)
      pids |> Enum.filter(&process_alive?/1) |> terminate_pids("KILL")
      File.rm(pid_path)
    end

    :ok
  rescue
    _error -> :ok
  end

  defp cleanup_droid_tree(_cleanup_context), do: :ok

  defp read_droid_pid_file(pid_path, expected_session) do
    with {:ok, contents} <- File.read(pid_path),
         [pid_line, session_line | _rest] <- String.split(contents, "\n", trim: true),
         true <- String.trim(session_line) == expected_session,
         {pid, ""} <- Integer.parse(String.trim(pid_line)),
         true <- pid > 0 do
      {:ok, pid}
    else
      _reason -> :error
    end
  end

  defp local_droid_pid_owned?(pid, session_id) when is_integer(pid) and is_binary(session_id) do
    case System.find_executable("ps") do
      nil ->
        false

      ps ->
        case System.cmd(ps, ["-p", Integer.to_string(pid), "-o", "command="], stderr_to_stdout: true) do
          {command_line, 0} ->
            String.contains?(command_line, "droid") or String.contains?(command_line, session_id)

          _ ->
            false
        end
    end
  rescue
    _error -> false
  end

  defp remote_cleanup_script(pid_path, session_id) do
    [
      "symphony_remote_cleanup_marker='__SYMPHONY_DROID_REMOTE_CLEANUP__'",
      "pid_file=#{shell_escape(pid_path)}",
      "expected_session=#{shell_escape(session_id)}",
      "[ -f \"$pid_file\" ] || exit 0",
      "droid_pid=\"$(sed -n '1p' \"$pid_file\" | tr -d '[:space:]')\"",
      "pid_session=\"$(sed -n '2p' \"$pid_file\" | tr -d '[:space:]')\"",
      "[ \"$pid_session\" = \"$expected_session\" ] || exit 0",
      "case \"$droid_pid\" in ''|*[!0-9]*) exit 0 ;; esac",
      "if ! kill -0 \"$droid_pid\" 2>/dev/null; then rm -f \"$pid_file\"; exit 0; fi",
      "droid_command_line=\"$(ps -p \"$droid_pid\" -o command= 2>/dev/null || true)\"",
      "case \"$droid_command_line\" in *droid*|*\"$expected_session\"*) ;; *) exit 0 ;; esac",
      "droid_tree_pids() {",
      "  root_pid=\"$1\"",
      "  case \"$root_pid\" in ''|*[!0-9]*) return 0 ;; esac",
      "  if command -v pgrep >/dev/null 2>&1; then",
      "    pgrep -P \"$root_pid\" -f . 2>/dev/null | while IFS= read -r child_pid; do",
      "      droid_tree_pids \"$child_pid\"",
      "    done",
      "  fi",
      "  printf '%s\\n' \"$root_pid\"",
      "}",
      "pids=\"$(droid_tree_pids \"$droid_pid\" | awk '!seen[$0]++')\"",
      "for pid in $pids; do kill -TERM \"$pid\" 2>/dev/null || true; done",
      "sleep 0.05",
      "for pid in $pids; do",
      "  if kill -0 \"$pid\" 2>/dev/null; then",
      "    kill -KILL \"$pid\" 2>/dev/null || true",
      "  fi",
      "done",
      "rm -f \"$pid_file\""
    ]
    |> Enum.join("\n")
  end

  defp port_os_pid(port) when is_port(port) do
    case :erlang.port_info(port, :os_pid) do
      {:os_pid, pid} when is_integer(pid) and pid > 0 -> pid
      _ -> nil
    end
  end

  defp process_tree_pids(nil), do: []

  defp process_tree_pids(pid) when is_integer(pid) and pid > 0 do
    children = child_pids(pid)

    Enum.flat_map(children, &process_tree_pids/1) ++ [pid]
  end

  defp child_pids(pid) when is_integer(pid) and pid > 0 do
    case System.find_executable("pgrep") do
      nil ->
        []

      pgrep ->
        case System.cmd(pgrep, ["-P", Integer.to_string(pid), "-f", "."], stderr_to_stdout: true) do
          {output, 0} ->
            output
            |> String.split("\n", trim: true)
            |> Enum.flat_map(&parse_pid/1)

          _ ->
            []
        end
    end
  rescue
    _error -> []
  end

  defp parse_pid(value) when is_binary(value) do
    case Integer.parse(String.trim(value)) do
      {pid, ""} when pid > 0 -> [pid]
      _ -> []
    end
  end

  defp terminate_pids([], _signal), do: :ok

  defp terminate_pids(pids, signal) when signal in ["TERM", "KILL"] do
    Enum.each(pids, fn pid ->
      case System.find_executable("kill") do
        nil ->
          :ok

        kill ->
          System.cmd(kill, ["-#{signal}", Integer.to_string(pid)], stderr_to_stdout: true)
          :ok
      end
    end)
  rescue
    _error -> :ok
  end

  defp process_alive?(pid) when is_integer(pid) and pid > 0 do
    case System.find_executable("kill") do
      nil ->
        false

      kill ->
        match?({_output, 0}, System.cmd(kill, ["-0", Integer.to_string(pid)], stderr_to_stdout: true))
    end
  rescue
    _error -> false
  end

  defp issue_identifier(%{identifier: identifier}) when is_binary(identifier) and identifier != "", do: identifier
  defp issue_identifier(%{id: issue_id}) when is_binary(issue_id) and issue_id != "", do: issue_id
  defp issue_identifier(_issue), do: "issue"

  defp issue_id_for_env(%{id: issue_id}) when is_binary(issue_id), do: issue_id
  defp issue_id_for_env(_issue), do: ""

  defp issue_id_for_log(%{id: issue_id}) when is_binary(issue_id), do: issue_id
  defp issue_id_for_log(_issue), do: "n/a"

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  defp blank_to_nil(value) when is_binary(value) do
    case String.trim(value) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp worker_host_for_log(nil), do: "local"
  defp worker_host_for_log(worker_host), do: worker_host

  defp shell_escape(value) when is_binary(value) do
    "'" <> String.replace(value, "'", "'\"'\"'") <> "'"
  end

  defp shell_escape(value), do: value |> to_string() |> shell_escape()

  defp default_on_message(_message), do: :ok
end

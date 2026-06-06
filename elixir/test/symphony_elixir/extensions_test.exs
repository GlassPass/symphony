defmodule SymphonyElixir.ExtensionsTest do
  use SymphonyElixir.TestSupport

  import Phoenix.ConnTest
  import Phoenix.LiveViewTest

  alias SymphonyElixir.Linear.Adapter
  alias SymphonyElixir.Linear.Issue
  alias SymphonyElixir.RuntimeStateFixtures
  alias SymphonyElixir.Tracker.Memory

  @endpoint SymphonyElixirWeb.Endpoint

  defmodule FakeLinearClient do
    def fetch_candidate_issues do
      send(self(), :fetch_candidate_issues_called)
      {:ok, Process.get({__MODULE__, :candidate_issues}, [:candidate])}
    end

    def fetch_issues_by_states(states) do
      send(self(), {:fetch_issues_by_states_called, states})
      {:ok, Process.get({__MODULE__, :issues_by_states}, states)}
    end

    def fetch_issue_states_by_ids(issue_ids) do
      send(self(), {:fetch_issue_states_by_ids_called, issue_ids})
      {:ok, Process.get({__MODULE__, :issue_states_by_ids}, issue_ids)}
    end

    def graphql(query, variables) do
      send(self(), {:graphql_called, query, variables})

      case Process.get({__MODULE__, :graphql_results}) do
        [result | rest] ->
          Process.put({__MODULE__, :graphql_results}, rest)
          result

        _ ->
          Process.get({__MODULE__, :graphql_result})
      end
    end
  end

  defmodule SlowOrchestrator do
    use GenServer

    def start_link(opts) do
      GenServer.start_link(__MODULE__, :ok, opts)
    end

    def init(:ok), do: {:ok, :ok}

    def handle_call(:snapshot, _from, state) do
      Process.sleep(25)
      {:reply, %{}, state}
    end

    def handle_call(:request_refresh, _from, state) do
      {:reply, :unavailable, state}
    end
  end

  defmodule StaticOrchestrator do
    use GenServer

    def start_link(opts) do
      name = Keyword.fetch!(opts, :name)
      GenServer.start_link(__MODULE__, opts, name: name)
    end

    def init(opts), do: {:ok, opts}

    def handle_call(:snapshot, _from, state) do
      {:reply, Keyword.fetch!(state, :snapshot), state}
    end

    def handle_call(:request_refresh, _from, state) do
      {:reply, Keyword.get(state, :refresh, :unavailable), state}
    end
  end

  setup do
    linear_client_module = Application.get_env(:symphony_elixir, :linear_client_module)

    on_exit(fn ->
      if is_nil(linear_client_module) do
        Application.delete_env(:symphony_elixir, :linear_client_module)
      else
        Application.put_env(:symphony_elixir, :linear_client_module, linear_client_module)
      end
    end)

    :ok
  end

  setup do
    endpoint_config = Application.get_env(:symphony_elixir, SymphonyElixirWeb.Endpoint, [])

    on_exit(fn ->
      Application.put_env(:symphony_elixir, SymphonyElixirWeb.Endpoint, endpoint_config)
    end)

    :ok
  end

  test "workflow store reloads changes, keeps last good workflow, and falls back when stopped" do
    ensure_workflow_store_running()
    assert {:ok, %{prompt: "You are an agent for this repository."}} = Workflow.current()

    write_workflow_file!(Workflow.workflow_file_path(), prompt: "Second prompt")
    send(WorkflowStore, :poll)

    assert_eventually(fn ->
      match?({:ok, %{prompt: "Second prompt"}}, Workflow.current())
    end)

    File.write!(Workflow.workflow_file_path(), "---\ntracker: [\n---\nBroken prompt\n")
    assert {:error, _reason} = WorkflowStore.force_reload()
    assert {:ok, %{prompt: "Second prompt"}} = Workflow.current()

    third_workflow = Path.join(Path.dirname(Workflow.workflow_file_path()), "THIRD_WORKFLOW.md")
    write_workflow_file!(third_workflow, prompt: "Third prompt")
    Workflow.set_workflow_file_path(third_workflow)
    assert {:ok, %{prompt: "Third prompt"}} = Workflow.current()

    assert :ok = Supervisor.terminate_child(SymphonyElixir.Supervisor, WorkflowStore)
    assert {:ok, %{prompt: "Third prompt"}} = WorkflowStore.current()
    assert :ok = WorkflowStore.force_reload()
    assert {:ok, _pid} = Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore)
  end

  test "workflow store cold-starts with reload_error and no cached workflow for initial load failures" do
    ensure_workflow_store_running()
    original_path = Workflow.workflow_file_path()

    try do
      terminate_workflow_store_child()

      for {label, prepare_invalid_workflow, expected_message} <- workflow_store_initial_load_error_cases() do
        path = Path.join(Path.dirname(original_path), "COLD_START_#{label}.md")
        make_workflow_file_writable(path)
        File.rm_rf(path)
        prepare_invalid_workflow.(path)
        Workflow.set_workflow_file_path(path)

        assert {:ok, _pid} = Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore)

        assert {:error, current_reason} = Workflow.current()
        assert Config.format_config_error(current_reason) =~ expected_message

        assert {:ok, %{workflow: nil, reload_error: status_reason}} = Workflow.current_status()
        assert Config.format_config_error(status_reason) =~ expected_message

        assert {:error, settings_reason} = Config.settings()
        assert Config.format_config_error(settings_reason) =~ expected_message

        make_workflow_file_writable(path)
        write_workflow_file!(path, tracker_kind: "memory", runtime_adapter: "codex")

        assert :ok = WorkflowStore.force_reload()
        assert {:ok, %{prompt: "You are an agent for this repository."}} = Workflow.current()
        assert {:ok, settings} = Config.settings()
        assert settings.runtime.adapter == "codex"

        terminate_workflow_store_child()
        make_workflow_file_writable(path)
        File.rm_rf(path)
      end
    after
      make_workflow_file_writable(Workflow.workflow_file_path())
      Workflow.set_workflow_file_path(original_path)
      write_workflow_file!(original_path)
      restart_workflow_store_child()
    end
  end

  test "workflow store start_link and poll callback cover missing-file error paths" do
    ensure_workflow_store_running()
    existing_path = Workflow.workflow_file_path()
    manual_path = Path.join(Path.dirname(existing_path), "MANUAL_WORKFLOW.md")
    missing_path = Path.join(Path.dirname(existing_path), "MANUAL_MISSING_WORKFLOW.md")

    assert :ok = Supervisor.terminate_child(SymphonyElixir.Supervisor, WorkflowStore)

    Workflow.set_workflow_file_path(missing_path)

    assert {:error, {:missing_workflow_file, ^missing_path, :enoent}} =
             WorkflowStore.force_reload()

    write_workflow_file!(manual_path, prompt: "Manual workflow prompt")
    Workflow.set_workflow_file_path(manual_path)

    assert {:ok, manual_pid} = WorkflowStore.start_link()
    assert Process.alive?(manual_pid)

    state = :sys.get_state(manual_pid)
    File.write!(manual_path, "---\ntracker: [\n---\nBroken prompt\n")
    assert {:noreply, returned_state} = WorkflowStore.handle_info(:poll, state)
    assert returned_state.workflow.prompt == "Manual workflow prompt"
    refute returned_state.stamp == nil
    assert_receive :poll, 1_100

    Workflow.set_workflow_file_path(missing_path)
    assert {:noreply, path_error_state} = WorkflowStore.handle_info(:poll, returned_state)
    assert path_error_state.workflow.prompt == "Manual workflow prompt"
    assert_receive :poll, 1_100

    Workflow.set_workflow_file_path(manual_path)
    File.rm!(manual_path)
    assert {:noreply, removed_state} = WorkflowStore.handle_info(:poll, path_error_state)
    assert removed_state.workflow.prompt == "Manual workflow prompt"
    assert_receive :poll, 1_100

    Process.exit(manual_pid, :normal)
    restart_result = Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore)

    assert match?({:ok, _pid}, restart_result) or
             match?({:error, {:already_started, _pid}}, restart_result)

    Workflow.set_workflow_file_path(existing_path)
    WorkflowStore.force_reload()
  end

  test "tracker delegates to memory and linear adapters" do
    issue = %Issue{id: "issue-1", identifier: "MT-1", state: "In Progress"}
    Application.put_env(:symphony_elixir, :memory_tracker_issues, [issue, %{id: "ignored"}])
    Application.put_env(:symphony_elixir, :memory_tracker_recipient, self())
    write_workflow_file!(Workflow.workflow_file_path(), tracker_kind: "memory")

    assert Config.settings!().tracker.kind == "memory"
    assert SymphonyElixir.Tracker.adapter() == Memory
    assert {:ok, [^issue]} = SymphonyElixir.Tracker.fetch_candidate_issues()
    assert {:ok, [^issue]} = SymphonyElixir.Tracker.fetch_issues_by_states([" in progress ", 42])
    assert {:ok, [^issue]} = SymphonyElixir.Tracker.fetch_issue_states_by_ids(["issue-1"])
    assert :ok = SymphonyElixir.Tracker.create_comment("issue-1", "comment")
    assert :ok = SymphonyElixir.Tracker.update_issue_state("issue-1", "Done")
    assert_receive {:memory_tracker_comment, "issue-1", "comment"}
    assert_receive {:memory_tracker_state_update, "issue-1", "Done"}

    Application.delete_env(:symphony_elixir, :memory_tracker_recipient)
    assert :ok = Memory.create_comment("issue-1", "quiet")
    assert :ok = Memory.update_issue_state("issue-1", "Quiet")

    write_workflow_file!(Workflow.workflow_file_path(), tracker_kind: "linear")
    assert SymphonyElixir.Tracker.adapter() == Adapter
  end

  test "memory tracker defaults to all issues and constrains explicit validation identifiers" do
    issues = [
      %Issue{id: "issue-dev-241", identifier: "DEV-241", state: "Planning"},
      %Issue{id: "issue-dev-285", identifier: "DEV-285", state: "In Progress"},
      %Issue{id: "issue-dev-300", identifier: "DEV-300", state: "Ready For Work"},
      %Issue{id: "issue-dev-287", identifier: "DEV-287", state: "Rework"}
    ]

    Application.put_env(:symphony_elixir, :memory_tracker_issues, issues)

    write_workflow_file!(Workflow.workflow_file_path(), tracker_kind: "memory")

    assert {:ok, default_candidates} = SymphonyElixir.Tracker.fetch_candidate_issues()
    assert Enum.map(default_candidates, & &1.identifier) == ["DEV-241", "DEV-285", "DEV-300", "DEV-287"]

    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      tracker_include_issue_identifiers: [" dev-241 ", "DEV-300", "", "DEV-300"]
    )

    assert Config.settings!().tracker.include_issue_identifiers == ["DEV-241", "DEV-300"]

    assert {:ok, constrained_candidates} = SymphonyElixir.Tracker.fetch_candidate_issues()
    assert Enum.map(constrained_candidates, & &1.identifier) == ["DEV-241", "DEV-300"]

    assert {:ok, constrained_by_state} =
             SymphonyElixir.Tracker.fetch_issues_by_states(["Planning", "Ready For Work", "Rework"])

    assert Enum.map(constrained_by_state, & &1.identifier) == ["DEV-241", "DEV-300"]

    assert {:ok, constrained_by_id} =
             SymphonyElixir.Tracker.fetch_issue_states_by_ids(["issue-dev-241", "issue-dev-285", "issue-dev-300"])

    assert Enum.map(constrained_by_id, & &1.identifier) == ["DEV-241", "DEV-300"]

    for issue_list <- [constrained_candidates, constrained_by_state, constrained_by_id] do
      refute Enum.any?(issue_list, &(&1.identifier in ["DEV-285", "DEV-287"]))
    end
  end

  test "linear adapter delegates reads and validates mutation responses" do
    Application.put_env(:symphony_elixir, :linear_client_module, FakeLinearClient)

    assert {:ok, [:candidate]} = Adapter.fetch_candidate_issues()
    assert_receive :fetch_candidate_issues_called

    assert {:ok, ["Todo"]} = Adapter.fetch_issues_by_states(["Todo"])
    assert_receive {:fetch_issues_by_states_called, ["Todo"]}

    assert {:ok, ["issue-1"]} = Adapter.fetch_issue_states_by_ids(["issue-1"])
    assert_receive {:fetch_issue_states_by_ids_called, ["issue-1"]}

    Process.put(
      {FakeLinearClient, :graphql_result},
      {:ok, %{"data" => %{"commentCreate" => %{"success" => true}}}}
    )

    assert :ok = Adapter.create_comment("issue-1", "hello")
    assert_receive {:graphql_called, create_comment_query, %{body: "hello", issueId: "issue-1"}}
    assert create_comment_query =~ "commentCreate"

    Process.put(
      {FakeLinearClient, :graphql_result},
      {:ok, %{"data" => %{"commentCreate" => %{"success" => false}}}}
    )

    assert {:error, :comment_create_failed} =
             Adapter.create_comment("issue-1", "broken")

    Process.put({FakeLinearClient, :graphql_result}, {:error, :boom})

    assert {:error, :boom} = Adapter.create_comment("issue-1", "boom")

    Process.put({FakeLinearClient, :graphql_result}, {:ok, %{"data" => %{}}})
    assert {:error, :comment_create_failed} = Adapter.create_comment("issue-1", "weird")

    Process.put({FakeLinearClient, :graphql_result}, :unexpected)
    assert {:error, :comment_create_failed} = Adapter.create_comment("issue-1", "odd")

    Process.put(
      {FakeLinearClient, :graphql_results},
      [
        {:ok,
         %{
           "data" => %{
             "issue" => %{"team" => %{"states" => %{"nodes" => [%{"id" => "state-1"}]}}}
           }
         }},
        {:ok, %{"data" => %{"issueUpdate" => %{"success" => true}}}}
      ]
    )

    assert :ok = Adapter.update_issue_state("issue-1", "Done")
    assert_receive {:graphql_called, state_lookup_query, %{issueId: "issue-1", stateName: "Done"}}
    assert state_lookup_query =~ "states"

    assert_receive {:graphql_called, update_issue_query, %{issueId: "issue-1", stateId: "state-1"}}

    assert update_issue_query =~ "issueUpdate"

    Process.put(
      {FakeLinearClient, :graphql_results},
      [
        {:ok,
         %{
           "data" => %{
             "issue" => %{"team" => %{"states" => %{"nodes" => [%{"id" => "state-1"}]}}}
           }
         }},
        {:ok, %{"data" => %{"issueUpdate" => %{"success" => false}}}}
      ]
    )

    assert {:error, :issue_update_failed} =
             Adapter.update_issue_state("issue-1", "Broken")

    Process.put({FakeLinearClient, :graphql_results}, [{:error, :boom}])

    assert {:error, :boom} = Adapter.update_issue_state("issue-1", "Boom")

    Process.put({FakeLinearClient, :graphql_results}, [{:ok, %{"data" => %{}}}])
    assert {:error, :state_not_found} = Adapter.update_issue_state("issue-1", "Missing")

    Process.put(
      {FakeLinearClient, :graphql_results},
      [
        {:ok,
         %{
           "data" => %{
             "issue" => %{"team" => %{"states" => %{"nodes" => [%{"id" => "state-1"}]}}}
           }
         }},
        {:ok, %{"data" => %{}}}
      ]
    )

    assert {:error, :issue_update_failed} = Adapter.update_issue_state("issue-1", "Weird")

    Process.put(
      {FakeLinearClient, :graphql_results},
      [
        {:ok,
         %{
           "data" => %{
             "issue" => %{"team" => %{"states" => %{"nodes" => [%{"id" => "state-1"}]}}}
           }
         }},
        :unexpected
      ]
    )

    assert {:error, :issue_update_failed} = Adapter.update_issue_state("issue-1", "Odd")
  end

  test "linear adapter constrains validation fetches by configured issue identifiers" do
    Application.put_env(:symphony_elixir, :linear_client_module, FakeLinearClient)

    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "linear",
      tracker_routing: "delegate",
      tracker_include_issue_identifiers: ["dev-241", "DEV-300"]
    )

    issues = [
      %Issue{id: "issue-dev-241", identifier: "DEV-241", state: "Planning"},
      %Issue{id: "issue-dev-285", identifier: "DEV-285", state: "In Progress"},
      %Issue{id: "issue-dev-300", identifier: "DEV-300", state: "Ready For Work"},
      %Issue{id: "issue-dev-287", identifier: "DEV-287", state: "Rework"}
    ]

    Process.put({FakeLinearClient, :candidate_issues}, issues)
    Process.put({FakeLinearClient, :issues_by_states}, issues)
    Process.put({FakeLinearClient, :issue_states_by_ids}, issues)

    assert {:ok, candidate_issues} = Adapter.fetch_candidate_issues()
    assert Enum.map(candidate_issues, & &1.identifier) == ["DEV-241", "DEV-300"]
    assert_receive :fetch_candidate_issues_called

    assert {:ok, terminal_issues} = Adapter.fetch_issues_by_states(["Done"])
    assert Enum.map(terminal_issues, & &1.identifier) == ["DEV-241", "DEV-300"]
    assert_receive {:fetch_issues_by_states_called, ["Done"]}

    assert {:ok, refreshed_issues} =
             Adapter.fetch_issue_states_by_ids(["issue-dev-241", "issue-dev-285", "issue-dev-300"])

    assert Enum.map(refreshed_issues, & &1.identifier) == ["DEV-241", "DEV-300"]
    assert_receive {:fetch_issue_states_by_ids_called, ["issue-dev-241", "issue-dev-285", "issue-dev-300"]}

    refute Enum.any?(candidate_issues, &(&1.identifier in ["DEV-285", "DEV-287"]))
    refute Enum.any?(terminal_issues, &(&1.identifier in ["DEV-285", "DEV-287"]))
    refute Enum.any?(refreshed_issues, &(&1.identifier in ["DEV-285", "DEV-287"]))
  end

  test "phoenix observability api preserves state, issue, and refresh responses" do
    snapshot = static_snapshot()
    orchestrator_name = Module.concat(__MODULE__, :ObservabilityApiOrchestrator)

    {:ok, _pid} =
      StaticOrchestrator.start_link(
        name: orchestrator_name,
        snapshot: snapshot,
        refresh: %{
          queued: true,
          coalesced: false,
          requested_at: DateTime.utc_now(),
          operations: ["poll", "reconcile"]
        }
      )

    start_test_endpoint(orchestrator: orchestrator_name, snapshot_timeout_ms: 50)

    conn = get(build_conn(), "/api/v1/state")
    state_payload = json_response(conn, 200)

    assert state_payload == %{
             "generated_at" => state_payload["generated_at"],
             "counts" => %{"running" => 1, "retrying" => 1},
             "running" => [
               %{
                 "issue_id" => "issue-http",
                 "issue_identifier" => "MT-HTTP",
                 "state" => "In Progress",
                 "phase" => "implementation",
                 "status" => "running",
                 "runtime_adapter" => "codex",
                 "model_id" => "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                 "worker_host" => nil,
                 "workspace_path" => "/tmp/symphony/MT-HTTP",
                 "session_id" => "thread-http",
                 "run_id" => "thread-http",
                 "turn_count" => 7,
                 "last_event" => "notification",
                 "last_message" => "rendered",
                 "started_at" => state_payload["running"] |> List.first() |> Map.fetch!("started_at"),
                 "last_event_at" => nil,
                 "failure_reason" => nil,
                 "timeout_reason" => nil,
                 "log_path" => "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
                 "log_reference" => %{
                   "label" => "runtime log",
                   "path" => "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
                   "url" => nil
                 },
                 "exit_code" => nil,
                 "duration_ms" => nil,
                 "droid_command" => nil,
                 "droid_argv" => nil,
                 "execution_identity" => nil,
                 "branch" => nil,
                 "routing" => %{
                   "assigned_to_worker" => true,
                   "assignee_id" => "human-1",
                   "delegate_id" => "agent-1",
                   "mode" => "delegate",
                   "source" => "linear_delegate_polling"
                 },
                 "tokens" => %{"input_tokens" => 4, "output_tokens" => 8, "total_tokens" => 12}
               }
             ],
             "retrying" => [
               %{
                 "issue_id" => "issue-retry",
                 "issue_identifier" => "MT-RETRY",
                 "attempt" => 2,
                 "due_at" => state_payload["retrying"] |> List.first() |> Map.fetch!("due_at"),
                 "error" => "droid timed out after 25ms",
                 "phase" => "qa",
                 "status" => "timed_out",
                 "runtime_adapter" => "droid",
                 "model_id" => "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                 "session_id" => "droid-retry-run",
                 "run_id" => "droid-retry-run",
                 "worker_host" => nil,
                 "workspace_path" => "/tmp/symphony/MT-RETRY",
                 "failure_reason" => nil,
                 "timeout_reason" => "droid timed out after 25ms",
                 "log_path" => "/tmp/symphony/MT-RETRY/.symphony/droid/droid-retry-run.log",
                 "log_reference" => %{
                   "label" => "runtime log",
                   "path" => "/tmp/symphony/MT-RETRY/.symphony/droid/droid-retry-run.log",
                   "url" => nil
                 },
                 "exit_code" => nil,
                 "duration_ms" => 25,
                 "routing" => %{
                   "assigned_to_worker" => true,
                   "assignee_id" => nil,
                   "delegate_id" => "agent-1",
                   "mode" => "delegate",
                   "source" => "linear_delegate_polling"
                 },
                 "droid_command" => "droid",
                 "droid_argv" => [
                   "exec",
                   "--cwd",
                   "/tmp/symphony/MT-RETRY",
                   "--output-format",
                   "json",
                   "--model",
                   "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                   "[prompt redacted]"
                 ],
                 "execution_identity" => %{
                   "whoami" => "gp-agent",
                   "home" => "/Users/gp-agent",
                   "pwd" => "/tmp/symphony/MT-RETRY",
                   "gp_instance" => "11",
                   "issue_identifier" => "MT-RETRY",
                   "run_id" => "droid-retry-run",
                   "droid_path" => "/Users/gp-agent/.local/bin/droid",
                   "process_owner" => "gp-agent"
                 },
                 "branch" => "gp-agent/MT-RETRY"
               }
             ],
             "codex_totals" => %{
               "input_tokens" => 4,
               "output_tokens" => 8,
               "total_tokens" => 12,
               "seconds_running" => 42.5
             },
             "polling" => %{
               "enabled?" => true,
               "checking?" => false,
               "next_poll_in_ms" => 2_000,
               "poll_interval_ms" => 10_000,
               "last_success_at" => "2026-06-05T10:00:00Z",
               "last_error" => %{
                 "at" => "2026-06-05T10:01:00Z",
                 "message" => "{:linear_api_status, 429}",
                 "type" => "linear_rate_limit"
               },
               "manual_refresh" => %{"method" => "POST", "path" => "/api/v1/refresh"},
               "routing" => %{
                 "tracker" => "linear",
                 "mode" => "delegate",
                 "source" => "linear_delegate_polling",
                 "scope" => %{"kind" => "team_key", "key" => "DEV"},
                 "active_states" => ["Planning", "Ready For Work", "In Progress", "Rework"],
                 "terminal_states" => ["Closed", "Cancelled", "Canceled", "Duplicate", "Done"]
               }
             },
             "runtime" => %{
               "service_cwd" => File.cwd!(),
               "workflow_path" => Workflow.workflow_file_path(),
               "runtime_adapter" => "codex",
               "codex_command" => "codex app-server",
               "droid_command" => "droid",
               "droid_model" => "custom:CLIProxyAPI-Codex-GPT-5.5-0",
               "droid_auto" => "medium",
               "worker_ssh_hosts" => ["gp-agent@localhost"],
               "branch" => "factory/symphony-clean-worktree-delegate-polling",
               "commit" => "0b1392cb2fd6a1f78a067c11d71e4a56651b784c"
             },
             "rate_limits" => %{"primary" => %{"remaining" => 11}}
           }

    conn = get(build_conn(), "/api/v1/MT-HTTP")
    issue_payload = json_response(conn, 200)

    assert issue_payload == %{
             "issue_identifier" => "MT-HTTP",
             "issue_id" => "issue-http",
             "run_id" => "thread-http",
             "phase" => "implementation",
             "status" => "running",
             "runtime_adapter" => "codex",
             "model_id" => "custom:CLIProxyAPI-Codex-GPT-5.5-0",
             "workspace" => %{
               "path" => "/tmp/symphony/MT-HTTP",
               "host" => nil
             },
             "log_reference" => %{
               "label" => "runtime log",
               "path" => "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
               "url" => nil
             },
             "failure_reason" => nil,
             "timeout_reason" => nil,
             "attempts" => %{"restart_count" => 0, "current_retry_attempt" => 0},
             "running" => %{
               "worker_host" => nil,
               "workspace_path" => "/tmp/symphony/MT-HTTP",
               "runtime_adapter" => "codex",
               "phase" => "implementation",
               "status" => "running",
               "model_id" => "custom:CLIProxyAPI-Codex-GPT-5.5-0",
               "session_id" => "thread-http",
               "run_id" => "thread-http",
               "turn_count" => 7,
               "state" => "In Progress",
               "started_at" => issue_payload["running"]["started_at"],
               "last_event" => "notification",
               "last_message" => "rendered",
               "last_event_at" => nil,
               "failure_reason" => nil,
               "timeout_reason" => nil,
               "log_path" => "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
               "log_reference" => %{
                 "label" => "runtime log",
                 "path" => "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
                 "url" => nil
               },
               "exit_code" => nil,
               "duration_ms" => nil,
               "droid_command" => nil,
               "droid_argv" => nil,
               "execution_identity" => nil,
               "branch" => nil,
               "routing" => %{
                 "assigned_to_worker" => true,
                 "assignee_id" => "human-1",
                 "delegate_id" => "agent-1",
                 "mode" => "delegate",
                 "source" => "linear_delegate_polling"
               },
               "tokens" => %{"input_tokens" => 4, "output_tokens" => 8, "total_tokens" => 12}
             },
             "retry" => nil,
             "logs" => %{
               "codex_session_logs" => [
                 %{
                   "label" => "runtime log",
                   "path" => "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
                   "url" => nil
                 }
               ]
             },
             "recent_events" => [],
             "last_error" => nil,
             "tracked" => %{}
           }

    conn = get(build_conn(), "/api/v1/MT-RETRY")

    assert %{
             "status" => "timed_out",
             "phase" => "qa",
             "run_id" => "droid-retry-run",
             "timeout_reason" => "droid timed out after 25ms",
             "retry" => %{
               "attempt" => 2,
               "status" => "timed_out",
               "error" => "droid timed out after 25ms",
               "droid_command" => "droid",
               "droid_argv" => [
                 "exec",
                 "--cwd",
                 "/tmp/symphony/MT-RETRY",
                 "--output-format",
                 "json",
                 "--model",
                 "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                 "[prompt redacted]"
               ],
               "execution_identity" => %{
                 "whoami" => "gp-agent",
                 "home" => "/Users/gp-agent",
                 "pwd" => "/tmp/symphony/MT-RETRY",
                 "gp_instance" => "11",
                 "issue_identifier" => "MT-RETRY",
                 "run_id" => "droid-retry-run",
                 "droid_path" => "/Users/gp-agent/.local/bin/droid",
                 "process_owner" => "gp-agent"
               },
               "branch" => "gp-agent/MT-RETRY",
               "log_reference" => %{
                 "path" => "/tmp/symphony/MT-RETRY/.symphony/droid/droid-retry-run.log"
               }
             }
           } =
             json_response(conn, 200)

    conn = get(build_conn(), "/api/v1/MT-MISSING")

    assert json_response(conn, 404) == %{
             "error" => %{"code" => "issue_not_found", "message" => "Issue not found"}
           }

    conn = post(build_conn(), "/api/v1/refresh", %{})

    assert %{"queued" => true, "coalesced" => false, "operations" => ["poll", "reconcile"]} =
             json_response(conn, 202)
  end

  test "phoenix observability api preserves 405, 404, and unavailable behavior" do
    unavailable_orchestrator = Module.concat(__MODULE__, :UnavailableOrchestrator)
    start_test_endpoint(orchestrator: unavailable_orchestrator, snapshot_timeout_ms: 5)

    assert json_response(post(build_conn(), "/api/v1/state", %{}), 405) ==
             %{"error" => %{"code" => "method_not_allowed", "message" => "Method not allowed"}}

    assert json_response(get(build_conn(), "/api/v1/refresh"), 405) ==
             %{"error" => %{"code" => "method_not_allowed", "message" => "Method not allowed"}}

    assert json_response(post(build_conn(), "/", %{}), 405) ==
             %{"error" => %{"code" => "method_not_allowed", "message" => "Method not allowed"}}

    assert json_response(post(build_conn(), "/api/v1/MT-1", %{}), 405) ==
             %{"error" => %{"code" => "method_not_allowed", "message" => "Method not allowed"}}

    assert json_response(get(build_conn(), "/unknown"), 404) ==
             %{"error" => %{"code" => "not_found", "message" => "Route not found"}}

    state_payload = json_response(get(build_conn(), "/api/v1/state"), 200)

    assert state_payload ==
             %{
               "generated_at" => state_payload["generated_at"],
               "error" => %{"code" => "snapshot_unavailable", "message" => "Snapshot unavailable"}
             }

    assert json_response(post(build_conn(), "/api/v1/refresh", %{}), 503) ==
             %{
               "error" => %{
                 "code" => "orchestrator_unavailable",
                 "message" => "Orchestrator is unavailable"
               }
             }
  end

  test "phoenix observability api preserves snapshot timeout behavior" do
    timeout_orchestrator = Module.concat(__MODULE__, :TimeoutOrchestrator)
    {:ok, _pid} = SlowOrchestrator.start_link(name: timeout_orchestrator)
    start_test_endpoint(orchestrator: timeout_orchestrator, snapshot_timeout_ms: 1)

    timeout_payload = json_response(get(build_conn(), "/api/v1/state"), 200)

    assert timeout_payload ==
             %{
               "generated_at" => timeout_payload["generated_at"],
               "error" => %{"code" => "snapshot_timeout", "message" => "Snapshot timed out"}
             }
  end

  test "dashboard bootstraps liveview from embedded static assets" do
    orchestrator_name = Module.concat(__MODULE__, :AssetOrchestrator)

    {:ok, _pid} =
      StaticOrchestrator.start_link(
        name: orchestrator_name,
        snapshot: static_snapshot(),
        refresh: %{
          queued: true,
          coalesced: false,
          requested_at: DateTime.utc_now(),
          operations: ["poll"]
        }
      )

    start_test_endpoint(orchestrator: orchestrator_name, snapshot_timeout_ms: 50)

    html = html_response(get(build_conn(), "/"), 200)
    assert html =~ "/dashboard.css"
    assert html =~ "/vendor/phoenix_html/phoenix_html.js"
    assert html =~ "/vendor/phoenix/phoenix.js"
    assert html =~ "/vendor/phoenix_live_view/phoenix_live_view.js"
    refute html =~ "/assets/app.js"
    refute html =~ "<style>"

    dashboard_css = response(get(build_conn(), "/dashboard.css"), 200)
    assert dashboard_css =~ ":root {"
    assert dashboard_css =~ ".status-badge-live"
    assert dashboard_css =~ "[data-phx-main].phx-connected .status-badge-live"
    assert dashboard_css =~ "[data-phx-main].phx-connected .status-badge-offline"

    phoenix_html_js = response(get(build_conn(), "/vendor/phoenix_html/phoenix_html.js"), 200)
    assert phoenix_html_js =~ "phoenix.link.click"

    phoenix_js = response(get(build_conn(), "/vendor/phoenix/phoenix.js"), 200)
    assert phoenix_js =~ "var Phoenix = (() => {"

    live_view_js =
      response(get(build_conn(), "/vendor/phoenix_live_view/phoenix_live_view.js"), 200)

    assert live_view_js =~ "var LiveView = (() => {"
  end

  test "dashboard liveview renders and refreshes over pubsub" do
    orchestrator_name = Module.concat(__MODULE__, :DashboardOrchestrator)
    snapshot = static_snapshot()

    {:ok, orchestrator_pid} =
      StaticOrchestrator.start_link(
        name: orchestrator_name,
        snapshot: snapshot,
        refresh: %{
          queued: true,
          coalesced: true,
          requested_at: DateTime.utc_now(),
          operations: ["poll"]
        }
      )

    start_test_endpoint(orchestrator: orchestrator_name, snapshot_timeout_ms: 50)

    {:ok, view, html} = live(build_conn(), "/")
    assert html =~ "Operations Dashboard"
    assert html =~ "MT-HTTP"
    assert html =~ "MT-RETRY"
    assert html =~ "rendered"
    assert html =~ "Runtime"
    assert html =~ "Live"
    assert html =~ "Offline"
    assert html =~ "Copy ID"
    assert html =~ "Codex update"
    assert html =~ "Adapter / phase"
    assert html =~ "codex"
    assert html =~ "implementation"
    assert html =~ "custom:CLIProxyAPI-Codex-GPT-5.5-0"
    assert html =~ "thread-http"
    assert html =~ "/tmp/symphony/MT-HTTP"
    assert html =~ "droid timed out after 25ms"
    assert html =~ "/tmp/symphony/MT-RETRY/.symphony/droid/droid-retry-run.log"
    assert html =~ "Polling"
    assert html =~ "linear_delegate_polling"
    assert html =~ "gp-agent@localhost"
    refute html =~ "data-runtime-clock="
    refute html =~ "setInterval(refreshRuntimeClocks"
    refute html =~ "Refresh now"
    refute html =~ "Transport"
    assert html =~ "status-badge-live"
    assert html =~ "status-badge-offline"

    updated_snapshot =
      put_in(snapshot.running, [
        %{
          issue_id: "issue-http",
          identifier: "MT-HTTP",
          state: "In Progress",
          runtime_adapter: "codex",
          session_id: "thread-http",
          turn_count: 8,
          last_codex_event: :notification,
          last_codex_message: %{
            event: :notification,
            message: %{
              payload: %{
                "method" => "codex/event/agent_message_content_delta",
                "params" => %{
                  "msg" => %{
                    "content" => "structured update"
                  }
                }
              }
            }
          },
          last_codex_timestamp: DateTime.utc_now(),
          codex_input_tokens: 10,
          codex_output_tokens: 12,
          codex_total_tokens: 22,
          started_at: DateTime.utc_now()
        }
      ])

    :sys.replace_state(orchestrator_pid, fn state ->
      Keyword.put(state, :snapshot, updated_snapshot)
    end)

    StatusDashboard.notify_update()

    assert_eventually(fn ->
      render(view) =~ "agent message content streaming: structured update"
    end)
  end

  test "dashboard liveview exposes runtime row metadata as visible text matching api payloads" do
    orchestrator_name = Module.concat(__MODULE__, :VisibleRuntimeDashboardOrchestrator)

    {:ok, _pid} =
      StaticOrchestrator.start_link(
        name: orchestrator_name,
        snapshot: visible_runtime_snapshot()
      )

    start_test_endpoint(orchestrator: orchestrator_name, snapshot_timeout_ms: 50)

    state_payload = json_response(get(build_conn(), "/api/v1/state"), 200)
    api_entries_by_issue = api_runtime_rows_by_issue(state_payload)

    {:ok, _view, html} = live(build_conn(), "/")

    for issue_identifier <- ["MT-QUEUED", "MT-RUNNING", "MT-FAILED", "MT-TIMEOUT"] do
      api_entry = Map.fetch!(api_entries_by_issue, issue_identifier)
      row_text = html |> dashboard_row_for_issue!(issue_identifier) |> visible_text()

      for value <- required_visible_runtime_values(api_entry) do
        assert row_text =~ value
      end
    end

    running_model_run_cell =
      html
      |> dashboard_row_for_issue!("MT-RUNNING")
      |> Floki.find("td")
      |> Enum.at(3)

    assert visible_text(running_model_run_cell) =~ "visible-running-run-id"
    assert visible_text(running_model_run_cell) =~ "Copy ID"

    assert [{"button", copy_button_attrs, _children}] = Floki.find(running_model_run_cell, "button")
    assert {"data-copy", "visible-running-run-id"} in copy_button_attrs
  end

  test "runtime state fixture exposes deterministic dashboard rows through api and liveview" do
    orchestrator_name = Module.concat(__MODULE__, :RuntimeRowsFixtureOrchestrator)
    start_supervised!({RuntimeStateFixtures, name: orchestrator_name, fixture: :runtime_rows})
    start_test_endpoint(orchestrator: orchestrator_name, snapshot_timeout_ms: 50)

    state_payload = json_response(get(build_conn(), "/api/v1/state"), 200)
    api_entries_by_issue = api_runtime_rows_by_issue(state_payload)

    assert state_payload["counts"] == %{"running" => 2, "retrying" => 2}
    assert state_payload["runtime"]["fixture"]["name"] == "runtime_rows"
    assert state_payload["runtime"]["fixture"]["mutates_linear"] == false
    assert state_payload["polling"]["routing"]["source"] == "observability_fixture"

    assert %{
             "VAL-022-QUEUED" => %{"status" => "queued", "phase" => "planning"},
             "VAL-022-RUNNING" => %{"status" => "running", "phase" => "implementation"},
             "VAL-022-FAILED" => %{
               "status" => "failed",
               "failure_reason" => "droid exec exited 42"
             },
             "VAL-022-TIMEOUT" => %{
               "status" => "timed_out",
               "timeout_reason" => "stall timeout after 600000ms"
             }
           } = api_entries_by_issue

    assert %{"run_id" => "fixture-queued-run-id"} =
             json_response(get(build_conn(), "/api/v1/VAL-022-QUEUED"), 200)

    assert %{"queued" => false, "operations" => ["fixture:runtime_rows"]} =
             json_response(post(build_conn(), "/api/v1/refresh", %{}), 202)

    {:ok, _view, html} = live(build_conn(), "/")

    for issue_identifier <- [
          "VAL-022-QUEUED",
          "VAL-022-RUNNING",
          "VAL-022-FAILED",
          "VAL-022-TIMEOUT"
        ] do
      api_entry = Map.fetch!(api_entries_by_issue, issue_identifier)
      row_text = html |> dashboard_row_for_issue!(issue_identifier) |> visible_text()

      for value <- required_visible_runtime_values(api_entry) do
        assert row_text =~ value
      end
    end
  end

  test "delegate revocation fixture exposes stopped and inert rows without Linear mutation" do
    orchestrator_name = Module.concat(__MODULE__, :DelegateRevocationFixtureOrchestrator)
    start_supervised!({RuntimeStateFixtures, name: orchestrator_name, fixture: :delegate_revocation})
    start_test_endpoint(orchestrator: orchestrator_name, snapshot_timeout_ms: 50)

    state_payload = json_response(get(build_conn(), "/api/v1/state"), 200)
    api_entries_by_issue = api_runtime_rows_by_issue(state_payload)

    assert state_payload["counts"] == %{"running" => 2, "retrying" => 0}
    assert state_payload["runtime"]["fixture"]["name"] == "delegate_revocation"
    assert state_payload["runtime"]["fixture"]["assertion"] == "VAL-SYMPHONY-024"
    assert state_payload["runtime"]["fixture"]["mutates_linear"] == false
    assert state_payload["runtime"]["fixture"]["protected_shared_issues"] == ["DEV-241", "DEV-300"]
    assert state_payload["polling"]["routing"]["source"] == "delegate_revocation_fixture"
    assert state_payload["polling"]["routing"]["mode"] == "delegate"
    assert state_payload["polling"]["routing"]["mutates_linear"] == false

    assert %{
             "VAL-024-QUEUED" => %{
               "status" => "routing_blocked",
               "phase" => "planning",
               "routing" => %{
                 "assigned_to_worker" => false,
                 "delegate_id" => nil,
                 "previous_delegate_id" => "fixture-gp-agent",
                 "revocation" => %{
                   "kind" => "removed",
                   "stopped_before_mutation" => true,
                   "mutation_surfaces" => %{
                     "linear_status" => false,
                     "workpad" => false,
                     "branch" => false,
                     "workspace" => false,
                     "pr" => false,
                     "evidence" => false
                   }
                 }
               }
             },
             "VAL-024-RUNNING" => %{
               "status" => "stopped",
               "phase" => "implementation",
               "failure_reason" => "routing-blocked: delegate mismatch expected fixture-gp-agent but found fixture-other-agent",
               "routing" => %{
                 "assigned_to_worker" => false,
                 "delegate_id" => "fixture-other-agent",
                 "previous_delegate_id" => "fixture-gp-agent",
                 "revocation" => %{
                   "kind" => "retargeted",
                   "stopped_before_mutation" => true
                 }
               }
             }
           } = api_entries_by_issue

    assert %{
             "status" => "stopped",
             "run_id" => "fixture-delegate-revocation-running-run-id",
             "running" => %{
               "routing" => %{
                 "assigned_to_worker" => false,
                 "delegate_id" => "fixture-other-agent",
                 "revocation" => %{
                   "mutation_surfaces" => %{
                     "linear_status" => false,
                     "branch" => false,
                     "workspace" => false,
                     "pr" => false,
                     "evidence" => false
                   }
                 }
               }
             }
           } =
             json_response(get(build_conn(), "/api/v1/VAL-024-RUNNING"), 200)

    assert %{
             "queued" => false,
             "operations" => ["fixture:delegate_revocation"],
             "fixture" => %{
               "name" => "delegate_revocation",
               "assertion" => "VAL-SYMPHONY-024",
               "mutates_linear" => false,
               "protected_shared_issues" => ["DEV-241", "DEV-300"]
             }
           } = json_response(post(build_conn(), "/api/v1/refresh", %{}), 202)

    {:ok, _view, html} = live(build_conn(), "/")

    for issue_identifier <- ["VAL-024-QUEUED", "VAL-024-RUNNING"] do
      api_entry = Map.fetch!(api_entries_by_issue, issue_identifier)
      row_text = html |> dashboard_row_for_issue!(issue_identifier) |> visible_text()

      for value <- required_visible_runtime_values(api_entry) do
        assert row_text =~ value
      end
    end
  end

  test "runtime state fixture env activation is explicit and fails closed for typos" do
    previous_fixture = System.get_env("SYMPHONY_OBSERVABILITY_FIXTURE")

    on_exit(fn ->
      restore_env("SYMPHONY_OBSERVABILITY_FIXTURE", previous_fixture)
    end)

    System.delete_env("SYMPHONY_OBSERVABILITY_FIXTURE")
    assert RuntimeStateFixtures.enabled_fixture() == :disabled

    System.put_env("SYMPHONY_OBSERVABILITY_FIXTURE", "runtime_rows")
    assert RuntimeStateFixtures.enabled_fixture() == {:ok, :runtime_rows}

    System.put_env("SYMPHONY_OBSERVABILITY_FIXTURE", "dashboard_runtime_rows")
    assert RuntimeStateFixtures.enabled_fixture() == {:ok, :runtime_rows}

    System.put_env("SYMPHONY_OBSERVABILITY_FIXTURE", "delegate_revocation")
    assert RuntimeStateFixtures.enabled_fixture() == {:ok, :delegate_revocation}

    System.put_env("SYMPHONY_OBSERVABILITY_FIXTURE", "delegate_revocation_rows")
    assert RuntimeStateFixtures.enabled_fixture() == {:ok, :delegate_revocation}

    System.put_env("SYMPHONY_OBSERVABILITY_FIXTURE", "safe_delegate_revocation")
    assert RuntimeStateFixtures.enabled_fixture() == {:ok, :delegate_revocation}

    System.put_env("SYMPHONY_OBSERVABILITY_FIXTURE", "unexpected")

    assert RuntimeStateFixtures.enabled_fixture() ==
             {:error, {:unsupported_observability_fixture, "unexpected"}}
  end

  test "dashboard liveview renders an unavailable state without crashing" do
    start_test_endpoint(
      orchestrator: Module.concat(__MODULE__, :MissingDashboardOrchestrator),
      snapshot_timeout_ms: 5
    )

    {:ok, _view, html} = live(build_conn(), "/")
    assert html =~ "Snapshot unavailable"
    assert html =~ "snapshot_unavailable"
  end

  test "http server serves embedded assets, accepts form posts, and rejects invalid hosts" do
    spec = HttpServer.child_spec(port: 0)
    assert spec.id == HttpServer
    assert spec.start == {HttpServer, :start_link, [[port: 0]]}

    assert :ignore = HttpServer.start_link(port: nil)
    assert HttpServer.bound_port() == nil

    snapshot = static_snapshot()
    orchestrator_name = Module.concat(__MODULE__, :BoundPortOrchestrator)

    refresh = %{
      queued: true,
      coalesced: false,
      requested_at: DateTime.utc_now(),
      operations: ["poll"]
    }

    server_opts = [
      host: "127.0.0.1",
      port: 0,
      orchestrator: orchestrator_name,
      snapshot_timeout_ms: 50
    ]

    start_supervised!({StaticOrchestrator, name: orchestrator_name, snapshot: snapshot, refresh: refresh})

    start_supervised!({HttpServer, server_opts})

    port = wait_for_bound_port()
    assert port == HttpServer.bound_port()

    response = Req.get!("http://127.0.0.1:#{port}/api/v1/state")
    assert response.status == 200
    assert response.body["counts"] == %{"running" => 1, "retrying" => 1}

    dashboard_css = Req.get!("http://127.0.0.1:#{port}/dashboard.css")
    assert dashboard_css.status == 200
    assert dashboard_css.body =~ ":root {"

    phoenix_js = Req.get!("http://127.0.0.1:#{port}/vendor/phoenix/phoenix.js")
    assert phoenix_js.status == 200
    assert phoenix_js.body =~ "var Phoenix = (() => {"

    refresh_response =
      Req.post!("http://127.0.0.1:#{port}/api/v1/refresh",
        headers: [{"content-type", "application/x-www-form-urlencoded"}],
        body: ""
      )

    assert refresh_response.status == 202
    assert refresh_response.body["queued"] == true

    method_not_allowed_response =
      Req.post!("http://127.0.0.1:#{port}/api/v1/state",
        headers: [{"content-type", "application/x-www-form-urlencoded"}],
        body: ""
      )

    assert method_not_allowed_response.status == 405
    assert method_not_allowed_response.body["error"]["code"] == "method_not_allowed"

    assert {:error, _reason} = HttpServer.start_link(host: "bad host", port: 0)
  end

  defp start_test_endpoint(overrides) do
    endpoint_config =
      :symphony_elixir
      |> Application.get_env(SymphonyElixirWeb.Endpoint, [])
      |> Keyword.merge(server: false, secret_key_base: String.duplicate("s", 64))
      |> Keyword.merge(overrides)

    Application.put_env(:symphony_elixir, SymphonyElixirWeb.Endpoint, endpoint_config)
    start_supervised!({SymphonyElixirWeb.Endpoint, []})
  end

  defp static_snapshot do
    %{
      running: [
        %{
          issue_id: "issue-http",
          identifier: "MT-HTTP",
          state: "In Progress",
          phase: "implementation",
          runtime_adapter: "codex",
          model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
          workspace_path: "/tmp/symphony/MT-HTTP",
          session_id: "thread-http",
          turn_count: 7,
          log_path: "/tmp/symphony/MT-HTTP/.symphony/droid/thread-http.log",
          codex_app_server_pid: nil,
          last_codex_message: "rendered",
          last_codex_timestamp: nil,
          last_codex_event: :notification,
          codex_input_tokens: 4,
          codex_output_tokens: 8,
          codex_total_tokens: 12,
          routing: %{
            assigned_to_worker: true,
            assignee_id: "human-1",
            delegate_id: "agent-1",
            mode: "delegate",
            source: "linear_delegate_polling"
          },
          started_at: DateTime.utc_now()
        }
      ],
      retrying: [
        %{
          issue_id: "issue-retry",
          identifier: "MT-RETRY",
          attempt: 2,
          due_in_ms: 2_000,
          error: "droid timed out after 25ms",
          phase: "qa",
          runtime_adapter: "droid",
          model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
          session_id: "droid-retry-run",
          workspace_path: "/tmp/symphony/MT-RETRY",
          log_path: "/tmp/symphony/MT-RETRY/.symphony/droid/droid-retry-run.log",
          duration_ms: 25,
          droid_command: "droid",
          droid_argv: [
            "exec",
            "--cwd",
            "/tmp/symphony/MT-RETRY",
            "--output-format",
            "json",
            "--model",
            "custom:CLIProxyAPI-Codex-GPT-5.5-0",
            "[prompt redacted]"
          ],
          execution_identity: %{
            whoami: "gp-agent",
            home: "/Users/gp-agent",
            pwd: "/tmp/symphony/MT-RETRY",
            gp_instance: "11",
            issue_identifier: "MT-RETRY",
            run_id: "droid-retry-run",
            droid_path: "/Users/gp-agent/.local/bin/droid",
            process_owner: "gp-agent"
          },
          branch: "gp-agent/MT-RETRY",
          routing: %{
            assigned_to_worker: true,
            assignee_id: nil,
            delegate_id: "agent-1",
            mode: "delegate",
            source: "linear_delegate_polling"
          }
        }
      ],
      codex_totals: %{input_tokens: 4, output_tokens: 8, total_tokens: 12, seconds_running: 42.5},
      polling: %{
        enabled?: true,
        checking?: false,
        next_poll_in_ms: 2_000,
        poll_interval_ms: 10_000,
        last_success_at: ~U[2026-06-05 10:00:00Z],
        last_error: %{
          at: ~U[2026-06-05 10:01:00Z],
          type: :linear_rate_limit,
          message: "{:linear_api_status, 429}"
        },
        manual_refresh: %{method: "POST", path: "/api/v1/refresh"},
        routing: %{
          tracker: "linear",
          mode: "delegate",
          source: "linear_delegate_polling",
          scope: %{kind: :team_key, key: "DEV"},
          active_states: ["Planning", "Ready For Work", "In Progress", "Rework"],
          terminal_states: ["Closed", "Cancelled", "Canceled", "Duplicate", "Done"]
        }
      },
      runtime: %{
        service_cwd: File.cwd!(),
        workflow_path: Workflow.workflow_file_path(),
        runtime_adapter: "codex",
        codex_command: "codex app-server",
        droid_command: "droid",
        droid_model: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
        droid_auto: "medium",
        worker_ssh_hosts: ["gp-agent@localhost"],
        branch: "factory/symphony-clean-worktree-delegate-polling",
        commit: "0b1392cb2fd6a1f78a067c11d71e4a56651b784c"
      },
      rate_limits: %{"primary" => %{"remaining" => 11}}
    }
  end

  defp visible_runtime_snapshot do
    %{
      static_snapshot()
      | running: [
          %{
            issue_id: "issue-visible-queued",
            identifier: "MT-QUEUED",
            state: "Planning",
            phase: "planning",
            status: "queued",
            runtime_adapter: "droid",
            model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
            workspace_path: "/tmp/symphony/visible-queued-workspace",
            session_id: nil,
            run_id: "visible-queued-run-id",
            turn_count: 0,
            log_path: "/tmp/symphony/logs/queued.log",
            codex_app_server_pid: nil,
            last_codex_message: nil,
            last_codex_timestamp: nil,
            last_codex_event: nil,
            codex_input_tokens: 0,
            codex_output_tokens: 0,
            codex_total_tokens: 0,
            routing: %{
              assigned_to_worker: true,
              assignee_id: nil,
              delegate_id: "agent-1",
              mode: "delegate",
              source: "linear_delegate_polling"
            },
            started_at: DateTime.utc_now()
          },
          %{
            issue_id: "issue-visible-running",
            identifier: "MT-RUNNING",
            state: "In Progress",
            phase: "implementation",
            status: "running",
            runtime_adapter: "droid",
            model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
            workspace_path: "/tmp/symphony/visible-running-workspace",
            session_id: "session-running",
            run_id: "visible-running-run-id",
            turn_count: 3,
            log_path: "/tmp/symphony/logs/running.log",
            codex_app_server_pid: nil,
            last_codex_message: "working",
            last_codex_timestamp: nil,
            last_codex_event: :notification,
            codex_input_tokens: 10,
            codex_output_tokens: 12,
            codex_total_tokens: 22,
            routing: %{
              assigned_to_worker: true,
              assignee_id: nil,
              delegate_id: "agent-1",
              mode: "delegate",
              source: "linear_delegate_polling"
            },
            started_at: DateTime.utc_now()
          }
        ],
        retrying: [
          %{
            issue_id: "issue-visible-failed",
            identifier: "MT-FAILED",
            attempt: 1,
            due_in_ms: 1_000,
            error: "agent exited after Droid failure",
            phase: "implementation",
            status: "failed",
            runtime_adapter: "droid",
            model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
            session_id: "session-failed",
            run_id: "visible-failed-run-id",
            worker_host: "gp-agent@localhost",
            workspace_path: "/tmp/symphony/visible-failed-workspace",
            failure_reason: "droid exec exited 42",
            timeout_reason: nil,
            log_path: "/tmp/symphony/logs/failed.log",
            exit_code: 42,
            duration_ms: 987,
            routing: %{
              assigned_to_worker: true,
              assignee_id: nil,
              delegate_id: "agent-1",
              mode: "delegate",
              source: "linear_delegate_polling"
            },
            droid_command: "droid",
            droid_argv: [
              "exec",
              "--cwd",
              "/tmp/symphony/visible-failed-workspace",
              "--output-format",
              "json",
              "--model",
              "custom:CLIProxyAPI-Codex-GPT-5.5-0",
              "[prompt redacted]"
            ],
            execution_identity: nil,
            branch: "gp-agent/MT-FAILED"
          },
          %{
            issue_id: "issue-visible-timeout",
            identifier: "MT-TIMEOUT",
            attempt: 2,
            due_in_ms: 2_000,
            error: "Droid stalled during QA",
            phase: "qa",
            status: "timed_out",
            runtime_adapter: "droid",
            model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
            session_id: "session-timeout",
            run_id: "visible-timeout-run-id",
            worker_host: "gp-agent@localhost",
            workspace_path: "/tmp/symphony/visible-timeout-workspace",
            failure_reason: nil,
            timeout_reason: "stall timeout after 600000ms",
            log_path: "/tmp/symphony/logs/timeout.log",
            exit_code: nil,
            duration_ms: 600_000,
            routing: %{
              assigned_to_worker: true,
              assignee_id: nil,
              delegate_id: "agent-1",
              mode: "delegate",
              source: "linear_delegate_polling"
            },
            droid_command: "droid",
            droid_argv: [
              "exec",
              "--cwd",
              "/tmp/symphony/visible-timeout-workspace",
              "--output-format",
              "json",
              "--model",
              "custom:CLIProxyAPI-Codex-GPT-5.5-0",
              "[prompt redacted]"
            ],
            execution_identity: nil,
            branch: "gp-agent/MT-TIMEOUT"
          }
        ]
    }
  end

  defp api_runtime_rows_by_issue(state_payload) do
    (state_payload["running"] ++ state_payload["retrying"])
    |> Map.new(fn entry -> {entry["issue_identifier"], entry} end)
  end

  defp required_visible_runtime_values(api_entry) do
    [
      api_entry["issue_identifier"],
      api_entry["issue_id"],
      api_entry["runtime_adapter"],
      api_entry["phase"],
      api_entry["status"],
      api_entry["model_id"],
      api_entry["run_id"],
      api_entry["workspace_path"],
      get_in(api_entry, ["log_reference", "path"]),
      api_entry["failure_reason"],
      api_entry["timeout_reason"]
    ]
    |> Enum.reject(&(is_nil(&1) or &1 == ""))
  end

  defp dashboard_row_for_issue!(html, issue_identifier) do
    {:ok, document} = Floki.parse_document(html)

    document
    |> Floki.find("tbody tr")
    |> Enum.find(fn row -> row |> visible_text() |> String.contains?(issue_identifier) end)
    |> case do
      nil -> flunk("expected dashboard row for #{issue_identifier}")
      row -> row
    end
  end

  defp visible_text(html_tree) do
    html_tree
    |> Floki.text()
    |> String.replace(~r/\s+/, " ")
    |> String.trim()
  end

  defp wait_for_bound_port do
    assert_eventually(fn ->
      is_integer(HttpServer.bound_port())
    end)

    HttpServer.bound_port()
  end

  defp assert_eventually(fun, attempts \\ 20)

  defp assert_eventually(fun, attempts) when attempts > 0 do
    if fun.() do
      true
    else
      Process.sleep(25)
      assert_eventually(fun, attempts - 1)
    end
  end

  defp assert_eventually(_fun, 0), do: flunk("condition not met in time")

  defp ensure_workflow_store_running do
    if Process.whereis(WorkflowStore) do
      :ok
    else
      case Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore) do
        {:ok, _pid} -> :ok
        {:error, {:already_started, _pid}} -> :ok
      end
    end
  end

  defp workflow_store_initial_load_error_cases do
    [
      {"missing",
       fn path ->
         File.rm(path)
       end, "Missing WORKFLOW.md"},
      {"unreadable",
       fn path ->
         File.write!(path, "---\nruntime:\n  adapter: codex\n---\nUnreadable prompt\n")
         File.chmod!(path, 0o000)
       end, "Missing WORKFLOW.md"},
      {"malformed",
       fn path ->
         File.write!(path, "---\nruntime: [\n---\nMalformed prompt\n")
       end, "Failed to parse WORKFLOW.md"},
      {"non_map",
       fn path ->
         File.write!(path, "---\n- runtime\n---\nNon-map prompt\n")
       end, "workflow front matter must decode to a map"}
    ]
  end

  defp terminate_workflow_store_child do
    case Process.whereis(WorkflowStore) do
      pid when is_pid(pid) ->
        _ = Supervisor.terminate_child(SymphonyElixir.Supervisor, WorkflowStore)

        if Process.alive?(pid) do
          Process.exit(pid, :normal)
        end

        :ok

      _ ->
        :ok
    end
  end

  defp restart_workflow_store_child do
    case Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore) do
      {:ok, _pid} -> :ok
      {:ok, _pid, _info} -> :ok
      {:error, {:already_started, _pid}} -> :ok
      {:error, :running} -> :ok
    end
  end

  defp make_workflow_file_writable(path) when is_binary(path) do
    if File.exists?(path) do
      File.chmod(path, 0o600)
    end

    :ok
  end
end

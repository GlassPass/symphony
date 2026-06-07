defmodule SymphonyElixir.OrchestratorStatusTest do
  use SymphonyElixir.TestSupport

  test "snapshot returns :timeout when snapshot server is unresponsive" do
    server_name = Module.concat(__MODULE__, :UnresponsiveSnapshotServer)
    parent = self()

    pid =
      spawn(fn ->
        Process.register(self(), server_name)
        send(parent, :snapshot_server_ready)

        receive do
          :stop -> :ok
        end
      end)

    assert_receive :snapshot_server_ready, 1_000
    assert Orchestrator.snapshot(server_name, 10) == :timeout

    send(pid, :stop)
  end

  test "orchestrator snapshot reflects last codex update and session id" do
    issue_id = "issue-snapshot"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-188",
      title: "Snapshot test",
      description: "Capture codex state",
      state: "In Progress",
      url: "https://example.org/issues/MT-188"
    }

    orchestrator_name = Module.concat(__MODULE__, :SnapshotOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: make_ref(),
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      turn_count: 0,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      started_at: started_at
    }

    state_with_issue =
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))

    :sys.replace_state(pid, fn _ -> state_with_issue end)

    now = DateTime.utc_now()

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :session_started,
         session_id: "thread-live-turn-live",
         timestamp: now
       }}
    )

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{method: "some-event"},
         timestamp: now
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.issue_id == issue_id
    assert snapshot_entry.session_id == "thread-live-turn-live"
    assert snapshot_entry.turn_count == 1
    assert snapshot_entry.last_codex_timestamp == now

    assert snapshot_entry.last_codex_message == %{
             event: :notification,
             message: %{method: "some-event"},
             timestamp: now
           }
  end

  test "orchestrator snapshot tracks codex thread totals and app-server pid" do
    issue_id = "issue-usage-snapshot"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-201",
      title: "Usage snapshot test",
      description: "Collect usage stats",
      state: "In Progress",
      url: "https://example.org/issues/MT-201"
    }

    orchestrator_name = Module.concat(__MODULE__, :UsageOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      turn_count: 0,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    now = DateTime.utc_now()

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :session_started,
         session_id: "thread-usage-turn-usage",
         timestamp: now
       }}
    )

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{
           "method" => "thread/tokenUsage/updated",
           "params" => %{
             "tokenUsage" => %{
               "total" => %{"inputTokens" => 12, "outputTokens" => 4, "totalTokens" => 16}
             }
           }
         },
         timestamp: now,
         codex_app_server_pid: "4242"
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.codex_app_server_pid == "4242"
    assert snapshot_entry.codex_input_tokens == 12
    assert snapshot_entry.codex_output_tokens == 4
    assert snapshot_entry.codex_total_tokens == 16
    assert snapshot_entry.turn_count == 1
    assert is_integer(snapshot_entry.runtime_seconds)

    send(pid, {:DOWN, process_ref, :process, self(), :normal})
    completed_state = :sys.get_state(pid)

    assert completed_state.codex_totals.input_tokens == 12
    assert completed_state.codex_totals.output_tokens == 4
    assert completed_state.codex_totals.total_tokens == 16
    assert is_integer(completed_state.codex_totals.seconds_running)
  end

  test "orchestrator snapshot tracks turn completed usage when present" do
    issue_id = "issue-turn-completed-usage"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-202",
      title: "Turn completed usage test",
      description: "Track final turn usage",
      state: "In Progress",
      url: "https://example.org/issues/MT-202"
    }

    orchestrator_name = Module.concat(__MODULE__, :TurnCompletedUsageOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :turn_completed,
         payload: %{
           method: "turn/completed",
           usage: %{"input_tokens" => "12", "output_tokens" => 4, "total_tokens" => 16}
         },
         timestamp: DateTime.utc_now()
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.codex_input_tokens == 12
    assert snapshot_entry.codex_output_tokens == 4
    assert snapshot_entry.codex_total_tokens == 16

    send(pid, {:DOWN, process_ref, :process, self(), :normal})
    completed_state = :sys.get_state(pid)
    assert completed_state.codex_totals.input_tokens == 12
    assert completed_state.codex_totals.output_tokens == 4
    assert completed_state.codex_totals.total_tokens == 16
  end

  test "orchestrator snapshot tracks codex token-count cumulative usage payloads" do
    issue_id = "issue-token-count-snapshot"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-220",
      title: "Token count snapshot test",
      description: "Validate token-count style payloads",
      state: "In Progress",
      url: "https://example.org/issues/MT-220"
    }

    orchestrator_name = Module.concat(__MODULE__, :TokenCountOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    now = DateTime.utc_now()

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{
           "method" => "codex/event/token_count",
           "params" => %{
             "msg" => %{
               "type" => "token_count",
               "info" => %{
                 "total_token_usage" => %{
                   "input_tokens" => "2",
                   "output_tokens" => 2,
                   "total_tokens" => 4
                 }
               }
             }
           }
         },
         timestamp: now
       }}
    )

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{
           "method" => "codex/event/token_count",
           "params" => %{
             "msg" => %{
               "type" => "token_count",
               "info" => %{
                 "total_token_usage" => %{
                   "prompt_tokens" => 10,
                   "completion_tokens" => 5,
                   "total_tokens" => 15
                 }
               }
             }
           }
         },
         timestamp: DateTime.utc_now()
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.codex_input_tokens == 10
    assert snapshot_entry.codex_output_tokens == 5
    assert snapshot_entry.codex_total_tokens == 15

    send(pid, {:DOWN, process_ref, :process, self(), :normal})
    completed_state = :sys.get_state(pid)

    assert completed_state.codex_totals.input_tokens == 10
    assert completed_state.codex_totals.output_tokens == 5
    assert completed_state.codex_totals.total_tokens == 15
  end

  test "orchestrator snapshot tracks codex rate-limit payloads" do
    issue_id = "issue-rate-limit-snapshot"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-221",
      title: "Rate limit snapshot test",
      description: "Capture codex rate limit state",
      state: "In Progress",
      url: "https://example.org/issues/MT-221"
    }

    orchestrator_name = Module.concat(__MODULE__, :RateLimitOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    rate_limits = %{
      "limit_id" => "codex",
      "primary" => %{"remaining" => 90, "limit" => 100},
      "secondary" => nil,
      "credits" => %{"has_credits" => false, "unlimited" => false, "balance" => nil}
    }

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{
           "method" => "codex/event/token_count",
           "params" => %{
             "msg" => %{
               "type" => "event_msg",
               "payload" => %{
                 "type" => "token_count",
                 "rate_limits" => rate_limits
               }
             }
           }
         },
         timestamp: DateTime.utc_now()
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert snapshot.rate_limits == rate_limits
  end

  test "orchestrator token accounting prefers total_token_usage over last_token_usage in token_count payloads" do
    issue_id = "issue-token-precedence"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-222",
      title: "Token precedence",
      description: "Prefer per-event deltas",
      state: "In Progress",
      url: "https://example.org/issues/MT-222"
    }

    orchestrator_name = Module.concat(__MODULE__, :TokenPrecedenceOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{
           "method" => "codex/event/token_count",
           "params" => %{
             "msg" => %{
               "type" => "event_msg",
               "payload" => %{
                 "type" => "token_count",
                 "info" => %{
                   "last_token_usage" => %{
                     "input_tokens" => 2,
                     "output_tokens" => 1,
                     "total_tokens" => 3
                   },
                   "total_token_usage" => %{
                     "input_tokens" => 200,
                     "output_tokens" => 100,
                     "total_tokens" => 300
                   }
                 }
               }
             }
           }
         },
         timestamp: DateTime.utc_now()
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.codex_input_tokens == 200
    assert snapshot_entry.codex_output_tokens == 100
    assert snapshot_entry.codex_total_tokens == 300
  end

  test "orchestrator token accounting accumulates monotonic thread token usage totals" do
    issue_id = "issue-thread-token-usage"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-223",
      title: "Thread token usage",
      description: "Accumulate absolute thread totals",
      state: "In Progress",
      url: "https://example.org/issues/MT-223"
    }

    orchestrator_name = Module.concat(__MODULE__, :ThreadTokenUsageOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    for usage <- [
          %{"input_tokens" => 8, "output_tokens" => 3, "total_tokens" => 11},
          %{"input_tokens" => 10, "output_tokens" => 4, "total_tokens" => 14}
        ] do
      send(
        pid,
        {:codex_worker_update, issue_id,
         %{
           event: :notification,
           payload: %{
             "method" => "thread/tokenUsage/updated",
             "params" => %{"tokenUsage" => %{"total" => usage}}
           },
           timestamp: DateTime.utc_now()
         }}
      )
    end

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.codex_input_tokens == 10
    assert snapshot_entry.codex_output_tokens == 4
    assert snapshot_entry.codex_total_tokens == 14
  end

  test "orchestrator token accounting ignores last_token_usage without cumulative totals" do
    issue_id = "issue-last-token-ignored"

    issue = %Issue{
      id: issue_id,
      identifier: "MT-224",
      title: "Last token ignored",
      description: "Ignore delta-only token reports",
      state: "In Progress",
      url: "https://example.org/issues/MT-224"
    }

    orchestrator_name = Module.concat(__MODULE__, :LastTokenIgnoredOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    initial_state = :sys.get_state(pid)
    process_ref = make_ref()
    started_at = DateTime.utc_now()

    running_entry = %{
      pid: self(),
      ref: process_ref,
      identifier: issue.identifier,
      issue: issue,
      session_id: nil,
      last_codex_message: nil,
      last_codex_timestamp: nil,
      last_codex_event: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      started_at: started_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         payload: %{
           "method" => "codex/event/token_count",
           "params" => %{
             "msg" => %{
               "type" => "event_msg",
               "payload" => %{
                 "type" => "token_count",
                 "info" => %{
                   "last_token_usage" => %{
                     "input_tokens" => 8,
                     "output_tokens" => 3,
                     "total_tokens" => 11
                   }
                 }
               }
             }
           }
         },
         timestamp: DateTime.utc_now()
       }}
    )

    snapshot = GenServer.call(pid, :snapshot)
    assert %{running: [snapshot_entry]} = snapshot
    assert snapshot_entry.codex_input_tokens == 0
    assert snapshot_entry.codex_output_tokens == 0
    assert snapshot_entry.codex_total_tokens == 0
  end

  test "orchestrator snapshot includes retry backoff entries" do
    orchestrator_name = Module.concat(__MODULE__, :RetryOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    retry_entry = %{
      attempt: 2,
      timer_ref: nil,
      due_at_ms: System.monotonic_time(:millisecond) + 5_000,
      identifier: "MT-500",
      error: "agent exited: :boom",
      session_id: "droid-MT-500-run",
      runtime_adapter: "droid",
      model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
      workspace_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-500",
      log_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-500/.symphony/droid/droid-MT-500-run.log",
      exit_code: 42,
      duration_ms: 987,
      droid_command: "droid",
      droid_argv: [
        "exec",
        "--cwd",
        "/Users/gp-agent/Code/glasspass-workspaces/MT-500",
        "--output-format",
        "json",
        "--model",
        "custom:CLIProxyAPI-Codex-GPT-5.5-0",
        "[prompt redacted]"
      ],
      execution_identity: %{
        whoami: "gp-agent",
        home: "/Users/gp-agent",
        pwd: "/Users/gp-agent/Code/glasspass-workspaces/MT-500",
        gp_instance: "11",
        issue_identifier: "MT-500",
        run_id: "droid-MT-500-run",
        droid_path: "/Users/gp-agent/.local/bin/droid",
        process_owner: "gp-agent"
      },
      branch: "gp-agent/MT-500",
      failure_reason: "droid exec exited 42",
      phase: "implementation",
      routing: %{
        assigned_to_worker: true,
        assignee_id: nil,
        delegate_id: "agent-1",
        mode: "delegate",
        source: "linear_delegate_polling"
      }
    }

    initial_state = :sys.get_state(pid)
    new_state = %{initial_state | retry_attempts: %{"mt-500" => retry_entry}}
    :sys.replace_state(pid, fn _ -> new_state end)

    snapshot = GenServer.call(pid, :snapshot)
    assert is_list(snapshot.retrying)

    assert [
             %{
               issue_id: "mt-500",
               attempt: 2,
               due_in_ms: due_in_ms,
               identifier: "MT-500",
               error: "agent exited: :boom",
               session_id: "droid-MT-500-run",
               runtime_adapter: "droid",
               model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
               workspace_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-500",
               log_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-500/.symphony/droid/droid-MT-500-run.log",
               exit_code: 42,
               duration_ms: 987,
               droid_command: "droid",
               droid_argv: [
                 "exec",
                 "--cwd",
                 "/Users/gp-agent/Code/glasspass-workspaces/MT-500",
                 "--output-format",
                 "json",
                 "--model",
                 "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                 "[prompt redacted]"
               ],
               execution_identity: %{
                 whoami: "gp-agent",
                 home: "/Users/gp-agent",
                 pwd: "/Users/gp-agent/Code/glasspass-workspaces/MT-500",
                 gp_instance: "11",
                 issue_identifier: "MT-500",
                 run_id: "droid-MT-500-run",
                 droid_path: "/Users/gp-agent/.local/bin/droid",
                 process_owner: "gp-agent"
               },
               branch: "gp-agent/MT-500",
               failure_reason: "droid exec exited 42",
               phase: "implementation",
               routing: %{
                 assigned_to_worker: true,
                 assignee_id: nil,
                 delegate_id: "agent-1",
                 mode: "delegate",
                 source: "linear_delegate_polling"
               }
             }
           ] = snapshot.retrying

    assert due_in_ms > 0
  end

  test "orchestrator snapshot includes poll countdown and checking status" do
    orchestrator_name = Module.concat(__MODULE__, :PollingSnapshotOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    now_ms = System.monotonic_time(:millisecond)

    :sys.replace_state(pid, fn state ->
      %{
        state
        | poll_interval_ms: 30_000,
          tick_timer_ref: nil,
          tick_token: make_ref(),
          next_poll_due_at_ms: now_ms + 4_000,
          poll_check_in_progress: false
      }
    end)

    snapshot = GenServer.call(pid, :snapshot)

    assert %{
             polling: %{
               checking?: false,
               poll_interval_ms: 30_000,
               next_poll_in_ms: due_in_ms
             }
           } = snapshot

    assert is_integer(due_in_ms)
    assert due_in_ms >= 0
    assert due_in_ms <= 4_000

    :sys.replace_state(pid, fn state ->
      %{state | poll_check_in_progress: true, next_poll_due_at_ms: nil}
    end)

    snapshot = GenServer.call(pid, :snapshot)
    assert %{polling: %{checking?: true, next_poll_in_ms: nil}} = snapshot
  end

  test "orchestrator snapshot exposes polling health, routing source, and runtime identity" do
    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_project_slug: nil,
      tracker_team_key: "DEV",
      tracker_routing: "delegate",
      tracker_active_states: ["Planning", "Ready For Work", "In Progress", "Rework"],
      worker_ssh_hosts: ["gp-agent@localhost"],
      poll_interval_ms: 10_000
    )

    orchestrator_name = Module.concat(__MODULE__, :PollingHealthOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    last_success_at = ~U[2026-06-05 10:00:00Z]
    last_error_at = ~U[2026-06-05 10:01:00Z]

    :sys.replace_state(pid, fn state ->
      %{
        state
        | poll_interval_ms: 10_000,
          last_poll_success_at: last_success_at,
          last_poll_error: {:linear_api_status, 429},
          last_poll_error_at: last_error_at,
          poll_check_in_progress: false
      }
    end)

    snapshot = GenServer.call(pid, :snapshot)

    assert snapshot.polling.enabled? == true
    assert snapshot.polling.poll_interval_ms == 10_000
    assert snapshot.polling.last_success_at == last_success_at

    assert snapshot.polling.last_error == %{
             at: last_error_at,
             type: :linear_rate_limit,
             message: "{:linear_api_status, 429}"
           }

    assert snapshot.polling.routing == %{
             tracker: "linear",
             mode: "delegate",
             source: "linear_delegate_polling",
             scope: %{kind: :team_key, key: "DEV"},
             active_states: ["Planning", "Ready For Work", "In Progress", "Rework"],
             terminal_states: ["Closed", "Cancelled", "Canceled", "Duplicate", "Done"]
           }

    assert snapshot.runtime.service_cwd == File.cwd!()
    assert snapshot.runtime.workflow_path == Workflow.workflow_file_path()
    assert snapshot.runtime.runtime_adapter == "codex"
    assert snapshot.runtime.worker_ssh_hosts == ["gp-agent@localhost"]
  end

  test "invalid runtime config keeps snapshots available and blocks poll dispatch" do
    Application.put_env(:symphony_elixir, :memory_tracker_issues, [])

    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      runtime_adapter: "droid",
      worker_ssh_hosts: ["gp-agent@localhost"],
      poll_interval_ms: 60_000
    )

    orchestrator_name = Module.concat(__MODULE__, :RuntimeConfigErrorOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    assert %{runtime: %{runtime_adapter: "droid", configuration_error: nil}} =
             Orchestrator.snapshot(orchestrator_name, 5_000)

    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      runtime_adapter: "unsupported-runtime",
      worker_ssh_hosts: ["gp-agent@localhost"],
      poll_interval_ms: 60_000
    )

    Application.put_env(:symphony_elixir, :memory_tracker_issues, [
      %Issue{
        id: "issue-runtime-config-error",
        identifier: "MT-CONFIG",
        title: "Invalid runtime config should not dispatch",
        state: "In Progress",
        assigned_to_worker: true
      }
    ])

    assert %{queued: true, operations: ["poll", "reconcile"]} =
             Orchestrator.request_refresh(orchestrator_name)

    send(pid, :run_poll_cycle)

    snapshot =
      wait_for_snapshot(
        pid,
        fn
          %{
            runtime: %{configuration_error: %{type: :configuration_error}},
            polling: %{last_error: %{type: :configuration_error}}
          } ->
            true

          _ ->
            false
        end,
        500
      )

    assert snapshot.running == []
    assert snapshot.retrying == []
    assert snapshot.runtime.runtime_adapter == "droid"
    assert snapshot.runtime.worker_ssh_hosts == ["gp-agent@localhost"]
    assert snapshot.runtime.configuration_error.message =~ "runtime.adapter"
    assert snapshot.polling.last_error.message =~ "runtime.adapter"

    api_payload = SymphonyElixirWeb.Presenter.state_payload(orchestrator_name, 5_000)
    assert api_payload.counts.running == 0
    assert api_payload.runtime.configuration_error.type == :configuration_error
    assert api_payload.runtime.runtime_adapter == "droid"

    File.write!(Workflow.workflow_file_path(), "---\nruntime: [\n---\nMalformed runtime config\n")
    assert {:error, _reason} = WorkflowStore.force_reload()
    send(pid, :run_poll_cycle)

    malformed_snapshot =
      wait_for_snapshot(
        pid,
        fn
          %{
            runtime: %{configuration_error: %{message: "Failed to parse WORKFLOW.md: " <> _}},
            polling: %{last_error: %{message: "{:workflow_parse_error" <> _}}
          } ->
            true

          _ ->
            false
        end,
        500
      )

    assert malformed_snapshot.running == []
    assert malformed_snapshot.runtime.runtime_adapter == "droid"
  end

  test "startup runtime config errors without a last valid config keep snapshots and dashboard payload available" do
    Application.put_env(:symphony_elixir, :memory_tracker_issues, [
      %Issue{
        id: "issue-startup-runtime-config-error",
        identifier: "MT-STARTUP-CONFIG",
        title: "Invalid startup runtime config should not dispatch",
        state: "In Progress",
        assigned_to_worker: true
      }
    ])

    original_path = Workflow.workflow_file_path()

    try do
      for {label, write_invalid_workflow, expected_message} <- startup_invalid_runtime_cases() do
        terminate_workflow_store_child()

        trace_file =
          Path.join(
            System.tmp_dir!(),
            "symphony-runtime-no-spawn-#{label}-#{System.unique_integer([:positive])}.trace"
          )

        fake_runtime = write_fake_runtime!(trace_file)
        write_invalid_workflow.(fake_runtime)

        assert {:ok, _pid} = Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore)
        assert {:error, reason} = Config.settings()
        assert Config.format_config_error(reason) =~ expected_message

        orchestrator_name =
          Module.concat(__MODULE__, "StartupInvalid#{Macro.camelize(label)}Orchestrator")

        {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

        try do
          snapshot = Orchestrator.snapshot(orchestrator_name, 5_000)
          assert is_map(snapshot)
          assert snapshot.running == []
          assert snapshot.retrying == []
          assert snapshot.polling.routing == nil
          assert snapshot.runtime.runtime_adapter == nil
          assert snapshot.runtime.worker_ssh_hosts == []
          assert snapshot.runtime.configuration_error.type == :configuration_error
          assert snapshot.runtime.configuration_error.message =~ expected_message

          api_payload = SymphonyElixirWeb.Presenter.state_payload(orchestrator_name, 5_000)
          refute Map.has_key?(api_payload, :error)
          assert api_payload.counts.running == 0
          assert api_payload.counts.retrying == 0
          assert api_payload.runtime.runtime_adapter == nil
          assert api_payload.runtime.worker_ssh_hosts == []
          assert api_payload.runtime.configuration_error.type == :configuration_error
          assert api_payload.runtime.configuration_error.message =~ expected_message

          # DashboardLive consumes the same presenter payload that backs the API; keep the
          # configuration error present for both surfaces even before any valid config exists.
          dashboard_payload = SymphonyElixirWeb.Presenter.state_payload(orchestrator_name, 5_000)
          assert dashboard_payload.runtime.configuration_error.type == :configuration_error
          assert dashboard_payload.runtime.configuration_error.message =~ expected_message

          assert %{queued: true, operations: ["poll", "reconcile"]} =
                   Orchestrator.request_refresh(orchestrator_name)

          send(pid, :run_poll_cycle)

          skipped_snapshot =
            wait_for_snapshot(
              pid,
              fn
                %{polling: %{last_error: %{type: :configuration_error}}} -> true
                _ -> false
              end,
              500
            )

          assert skipped_snapshot.running == []
          assert skipped_snapshot.retrying == []
          assert skipped_snapshot.runtime.configuration_error.message =~ expected_message
          refute File.exists?(trace_file)
        after
          if Process.alive?(pid) do
            Process.exit(pid, :normal)
          end

          terminate_workflow_store_child()
          make_workflow_file_writable(Workflow.workflow_file_path())
          File.rm_rf(fake_runtime)
          File.rm_rf(trace_file)
        end
      end
    after
      make_workflow_file_writable(Workflow.workflow_file_path())
      Workflow.set_workflow_file_path(original_path)
      write_workflow_file!(original_path)
      restart_workflow_store_child()
    end
  end

  test "supervised cold-start configuration errors keep the HTTP API available without dispatch" do
    Application.put_env(:symphony_elixir, :memory_tracker_issues, [
      %Issue{
        id: "issue-supervised-cold-start-config-error",
        identifier: "MT-SUPERVISED-COLD",
        title: "Supervised cold-start config error should not dispatch",
        state: "In Progress",
        assigned_to_worker: true
      }
    ])

    original_path = Workflow.workflow_file_path()
    missing_path = Path.join(Path.dirname(original_path), "SUPERVISED_MISSING_WORKFLOW.md")
    orchestrator_name = Module.concat(__MODULE__, :SupervisedColdStartOrchestrator)

    try do
      stop_default_http_server()
      terminate_workflow_store_child()
      make_workflow_file_writable(missing_path)
      File.rm_rf(missing_path)
      Workflow.set_workflow_file_path(missing_path)

      assert {:ok, _pid} = Supervisor.restart_child(SymphonyElixir.Supervisor, WorkflowStore)
      {:ok, orchestrator_pid} = Orchestrator.start_link(name: orchestrator_name)

      start_supervised!({HttpServer, port: 0, orchestrator: orchestrator_name, snapshot_timeout_ms: 50})
      port = wait_for_bound_port()

      response = Req.get!("http://127.0.0.1:#{port}/api/v1/state")
      assert response.status == 200
      assert response.body["counts"] == %{"running" => 0, "retrying" => 0}
      assert get_in(response.body, ["runtime", "runtime_adapter"]) == nil
      assert get_in(response.body, ["runtime", "worker_ssh_hosts"]) == []
      assert get_in(response.body, ["runtime", "configuration_error", "type"]) == "configuration_error"
      assert get_in(response.body, ["runtime", "configuration_error", "message"]) =~ "Missing WORKFLOW.md"

      assert %{queued: true, operations: ["poll", "reconcile"]} =
               Orchestrator.request_refresh(orchestrator_name)

      send(orchestrator_pid, :run_poll_cycle)

      skipped_snapshot =
        wait_for_snapshot(orchestrator_pid, fn
          %{polling: %{last_error: %{type: :configuration_error}}} -> true
          _ -> false
        end)

      assert skipped_snapshot.running == []
      assert skipped_snapshot.retrying == []

      response = Req.get!("http://127.0.0.1:#{port}/api/v1/state")
      assert response.status == 200
      assert response.body["counts"] == %{"running" => 0, "retrying" => 0}
      assert get_in(response.body, ["runtime", "configuration_error", "message"]) =~ "Missing WORKFLOW.md"
    after
      make_workflow_file_writable(missing_path)
      File.rm_rf(missing_path)
      terminate_workflow_store_child()
      Workflow.set_workflow_file_path(original_path)
      write_workflow_file!(original_path)
      restart_workflow_store_child()
    end
  end

  test "retry processing observes invalid runtime config without spawning a runtime" do
    Application.put_env(:symphony_elixir, :memory_tracker_issues, [
      %Issue{
        id: "issue-runtime-retry-config-error",
        identifier: "MT-RETRY-CONFIG",
        title: "Retry should stop at config validation",
        state: "In Progress",
        assigned_to_worker: true
      }
    ])

    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      runtime_adapter: "droid",
      poll_interval_ms: 60_000
    )

    orchestrator_name = Module.concat(__MODULE__, :RuntimeConfigRetryOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    retry_token = make_ref()
    initial_state = :sys.get_state(pid)

    :sys.replace_state(pid, fn _state ->
      %{
        initial_state
        | running: %{},
          claimed: MapSet.new(["issue-runtime-retry-config-error"]),
          retry_attempts: %{
            "issue-runtime-retry-config-error" => %{
              attempt: 1,
              timer_ref: nil,
              retry_token: retry_token,
              due_at_ms: System.monotonic_time(:millisecond),
              identifier: "MT-RETRY-CONFIG",
              error: "previous runtime failure",
              runtime_adapter: "droid",
              model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
              session_id: "droid-MT-RETRY-CONFIG-run",
              log_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG/.symphony/droid/droid-MT-RETRY-CONFIG-run.log",
              droid_command: "droid",
              droid_argv: [
                "exec",
                "--cwd",
                "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG",
                "--output-format",
                "json",
                "--model",
                "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                "[prompt redacted]"
              ],
              execution_identity: %{
                whoami: "gp-agent",
                home: "/Users/gp-agent",
                pwd: "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG",
                gp_instance: "11",
                issue_identifier: "MT-RETRY-CONFIG",
                run_id: "droid-MT-RETRY-CONFIG-run",
                droid_path: "/Users/gp-agent/.local/bin/droid",
                process_owner: "gp-agent"
              },
              branch: "gp-agent/MT-RETRY-CONFIG",
              phase: "implementation",
              worker_host: nil,
              workspace_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG",
              routing: nil,
              failure_reason: nil,
              timeout_reason: nil,
              status: "failed"
            }
          }
      }
    end)

    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      runtime_adapter: "not-a-real-runtime",
      poll_interval_ms: 60_000
    )

    send(pid, {:retry_issue, "issue-runtime-retry-config-error", retry_token})

    snapshot =
      wait_for_snapshot(
        pid,
        fn
          %{retrying: [%{error: "configuration error: " <> _}], runtime: %{configuration_error: %{}}} ->
            true

          _ ->
            false
        end,
        500
      )

    assert snapshot.running == []

    assert [
             %{
               attempt: 2,
               identifier: "MT-RETRY-CONFIG",
               runtime_adapter: "droid",
               model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
               session_id: "droid-MT-RETRY-CONFIG-run",
               log_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG/.symphony/droid/droid-MT-RETRY-CONFIG-run.log",
               droid_command: "droid",
               droid_argv: [
                 "exec",
                 "--cwd",
                 "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG",
                 "--output-format",
                 "json",
                 "--model",
                 "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                 "[prompt redacted]"
               ],
               execution_identity: %{
                 whoami: "gp-agent",
                 home: "/Users/gp-agent",
                 pwd: "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG",
                 gp_instance: "11",
                 issue_identifier: "MT-RETRY-CONFIG",
                 run_id: "droid-MT-RETRY-CONFIG-run",
                 droid_path: "/Users/gp-agent/.local/bin/droid",
                 process_owner: "gp-agent"
               },
               branch: "gp-agent/MT-RETRY-CONFIG",
               workspace_path: "/Users/gp-agent/Code/glasspass-workspaces/MT-RETRY-CONFIG",
               status: "failed",
               failure_reason: "configuration error: " <> _
             }
           ] = snapshot.retrying

    assert snapshot.runtime.runtime_adapter == "droid"
    assert snapshot.runtime.configuration_error.message =~ "runtime.adapter"
  end

  test "orchestrator triggers an immediate poll cycle shortly after startup" do
    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_api_token: nil,
      poll_interval_ms: 5_000
    )

    orchestrator_name = Module.concat(__MODULE__, :ImmediateStartupOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    assert %{polling: %{checking?: true}} =
             wait_for_snapshot(
               pid,
               fn
                 %{polling: %{checking?: true}} ->
                   true

                 _ ->
                   false
               end,
               500
             )

    assert %{
             polling: %{
               checking?: false,
               next_poll_in_ms: next_poll_in_ms,
               poll_interval_ms: 5_000
             }
           } =
             wait_for_snapshot(
               pid,
               fn
                 %{polling: %{checking?: false, next_poll_in_ms: due_in_ms}}
                 when is_integer(due_in_ms) and due_in_ms <= 5_000 ->
                   true

                 _ ->
                   false
               end,
               500
             )

    assert is_integer(next_poll_in_ms)
    assert next_poll_in_ms >= 0
  end

  test "orchestrator poll cycle resets next refresh countdown after a check" do
    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_api_token: nil,
      poll_interval_ms: 50
    )

    orchestrator_name = Module.concat(__MODULE__, :PollCycleOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    :sys.replace_state(pid, fn state ->
      %{
        state
        | poll_interval_ms: 50,
          poll_check_in_progress: true,
          next_poll_due_at_ms: nil
      }
    end)

    send(pid, :run_poll_cycle)

    snapshot =
      wait_for_snapshot(pid, fn
        %{polling: %{checking?: false, poll_interval_ms: 50, next_poll_in_ms: next_poll_in_ms}}
        when is_integer(next_poll_in_ms) and next_poll_in_ms <= 50 ->
          true

        _ ->
          false
      end)

    assert %{
             polling: %{
               checking?: false,
               poll_interval_ms: 50,
               next_poll_in_ms: next_poll_in_ms
             }
           } = snapshot

    assert is_integer(next_poll_in_ms)
    assert next_poll_in_ms >= 0
    assert next_poll_in_ms <= 50
  end

  test "orchestrator restarts stalled workers with retry backoff" do
    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_api_token: nil,
      codex_stall_timeout_ms: 1_000
    )

    issue_id = "issue-stall"
    orchestrator_name = Module.concat(__MODULE__, :StallOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    worker_pid =
      spawn(fn ->
        receive do
          :done -> :ok
        end
      end)

    stale_activity_at = DateTime.add(DateTime.utc_now(), -5, :second)
    initial_state = :sys.get_state(pid)

    running_entry = %{
      pid: worker_pid,
      ref: make_ref(),
      identifier: "MT-STALL",
      issue: %Issue{id: issue_id, identifier: "MT-STALL", state: "In Progress"},
      session_id: "thread-stall-turn-stall",
      last_codex_message: nil,
      last_codex_timestamp: stale_activity_at,
      last_codex_event: :notification,
      started_at: stale_activity_at
    }

    :sys.replace_state(pid, fn _ ->
      initial_state
      |> Map.put(:running, %{issue_id => running_entry})
      |> Map.put(:claimed, MapSet.put(initial_state.claimed, issue_id))
    end)

    send(pid, :tick)
    Process.sleep(100)
    state = :sys.get_state(pid)

    refute Process.alive?(worker_pid)
    refute Map.has_key?(state.running, issue_id)

    assert %{
             attempt: 1,
             due_at_ms: due_at_ms,
             identifier: "MT-STALL",
             error: "stalled for " <> _
           } = state.retry_attempts[issue_id]

    assert is_integer(due_at_ms)
    remaining_ms = due_at_ms - System.monotonic_time(:millisecond)
    assert remaining_ms >= 9_500
    assert remaining_ms <= 10_500
  end

  test "orchestrator keeps silent droid workers alive when heartbeat refreshed activity" do
    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      runtime_adapter: "droid",
      droid_stall_timeout_ms: 100,
      max_retry_backoff_ms: 10_000,
      poll_interval_ms: 60_000
    )

    issue_id = "issue-droid-heartbeat"
    issue = %Issue{id: issue_id, identifier: "MT-DROID-HEARTBEAT", state: "In Progress", assigned_to_worker: true}
    Application.put_env(:symphony_elixir, :memory_tracker_issues, [issue])

    orchestrator_name = Module.concat(__MODULE__, :DroidHeartbeatOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      Application.put_env(:symphony_elixir, :memory_tracker_issues, [])

      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    worker_pid =
      spawn(fn ->
        receive do
          :done -> :ok
        end
      end)

    on_exit(fn ->
      if Process.alive?(worker_pid) do
        Process.exit(worker_pid, :kill)
      end
    end)

    stale_started_at = DateTime.add(DateTime.utc_now(), -5, :second)
    initial_state = :sys.get_state(pid)

    running_entry = %{
      pid: worker_pid,
      ref: make_ref(),
      identifier: issue.identifier,
      issue: issue,
      worker_host: nil,
      workspace_path: "/tmp/MT-DROID-HEARTBEAT",
      runtime_adapter: "droid",
      phase: "implementation",
      status: "running",
      session_id: "droid-MT-DROID-HEARTBEAT-run",
      last_codex_message: nil,
      last_codex_timestamp: stale_started_at,
      last_codex_event: :session_started,
      codex_app_server_pid: nil,
      codex_input_tokens: 0,
      codex_output_tokens: 0,
      codex_total_tokens: 0,
      codex_last_reported_input_tokens: 0,
      codex_last_reported_output_tokens: 0,
      codex_last_reported_total_tokens: 0,
      model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
      log_path: "/tmp/MT-DROID-HEARTBEAT/.symphony/droid/run.log",
      exit_code: nil,
      duration_ms: nil,
      droid_command: "droid",
      droid_argv: ["exec", "--cwd", "/tmp/MT-DROID-HEARTBEAT", "--output-format", "json"],
      execution_identity: nil,
      branch: nil,
      failure_reason: nil,
      timeout_reason: nil,
      turn_count: 1,
      retry_attempt: 1,
      started_at: stale_started_at
    }

    :sys.replace_state(pid, fn _ ->
      %{
        initial_state
        | running: %{issue_id => running_entry},
          claimed: MapSet.put(initial_state.claimed, issue_id)
      }
    end)

    send(
      pid,
      {:codex_worker_update, issue_id,
       %{
         event: :notification,
         runtime_adapter: "droid",
         session_id: "droid-MT-DROID-HEARTBEAT-run",
         timestamp: DateTime.utc_now(),
         payload: %{"method" => "droid/heartbeat", "params" => %{status: "running", duration_ms: 125}}
       }}
    )

    Process.sleep(20)
    send(pid, :run_poll_cycle)
    Process.sleep(100)
    state = :sys.get_state(pid)

    assert Process.alive?(worker_pid)
    assert Map.has_key?(state.running, issue_id)
    refute Map.has_key?(state.retry_attempts, issue_id)
  end

  test "orchestrator droid stall timeout runs after_run cleanup before retry diagnostics" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-droid-stall-after-run-#{System.unique_integer([:positive])}"
      )

    try do
      Application.put_env(:symphony_elixir, :memory_tracker_issues, [])

      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "DEV-STALL-FINALIZER")
      slot_marker = Path.join(workspace, ".symphony-worker-slot")
      after_run_marker = Path.join(test_root, "after-run.log")

      File.mkdir_p!(workspace)
      File.write!(slot_marker, "11\n")

      write_workflow_file!(Workflow.workflow_file_path(),
        tracker_kind: "memory",
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_stall_timeout_ms: 50,
        max_retry_backoff_ms: 10_000,
        poll_interval_ms: 60_000,
        hook_after_run: "printf 'after-run\\n' >> #{after_run_marker}; rm -f .symphony-worker-slot"
      )

      issue_id = "issue-droid-stall-finalizer"
      issue = %Issue{id: issue_id, identifier: "DEV-STALL-FINALIZER", state: "In Progress", assigned_to_worker: true}
      orchestrator_name = Module.concat(__MODULE__, :DroidStallAfterRunOrchestrator)
      {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

      on_exit(fn ->
        if Process.alive?(pid) do
          Process.exit(pid, :normal)
        end
      end)

      worker_pid =
        spawn(fn ->
          receive do
            :done -> :ok
          end
        end)

      on_exit(fn ->
        if Process.alive?(worker_pid) do
          Process.exit(worker_pid, :kill)
        end
      end)

      stale_activity_at = DateTime.add(DateTime.utc_now(), -5, :second)
      initial_state = :sys.get_state(pid)

      running_entry = %{
        pid: worker_pid,
        ref: make_ref(),
        identifier: issue.identifier,
        issue: issue,
        worker_host: nil,
        workspace_path: workspace,
        runtime_adapter: "droid",
        phase: "implementation",
        status: "running",
        session_id: "droid-DEV-STALL-FINALIZER-run",
        last_codex_message: nil,
        last_codex_timestamp: stale_activity_at,
        last_codex_event: :session_started,
        codex_app_server_pid: nil,
        codex_input_tokens: 0,
        codex_output_tokens: 0,
        codex_total_tokens: 0,
        codex_last_reported_input_tokens: 0,
        codex_last_reported_output_tokens: 0,
        codex_last_reported_total_tokens: 0,
        model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
        log_path: Path.join([workspace, ".symphony", "droid", "run.log"]),
        exit_code: nil,
        duration_ms: nil,
        droid_command: "droid",
        droid_argv: ["exec", "--cwd", workspace, "--output-format", "json"],
        execution_identity: nil,
        branch: nil,
        failure_reason: nil,
        timeout_reason: nil,
        turn_count: 1,
        retry_attempt: 1,
        started_at: stale_activity_at
      }

      :sys.replace_state(pid, fn _ ->
        %{
          initial_state
          | running: %{issue_id => running_entry},
            claimed: MapSet.put(initial_state.claimed, issue_id)
        }
      end)

      send(pid, :run_poll_cycle)

      snapshot =
        wait_for_snapshot(
          pid,
          fn
            %{retrying: [%{issue_id: ^issue_id, status: "timed_out"}]} -> true
            _ -> false
          end,
          1_000
        )

      refute Process.alive?(worker_pid)
      assert File.read!(after_run_marker) == "after-run\n"
      refute File.exists?(slot_marker)

      assert [
               %{
                 issue_id: ^issue_id,
                 status: "timed_out",
                 timeout_reason: "stalled for " <> _,
                 workspace_path: ^workspace
               }
             ] = snapshot.retrying
    after
      File.rm_rf(test_root)
    end
  end

  test "orchestrator droid stall timeout cleans SSH process tree before retry diagnostics" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-droid-stall-cleanup-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    previous_ssh_config = System.get_env("SYMPHONY_SSH_CONFIG")

    on_exit(fn ->
      restore_env("PATH", previous_path)
      restore_env("SYMPHONY_SSH_CONFIG", previous_ssh_config)
    end)

    parent_pid_file = Path.join(test_root, "remote-parent.pid")
    child_pid_file = Path.join(test_root, "remote-child.pid")
    sentinel_pid_file = Path.join(test_root, "sentinel.pid")

    try do
      Application.put_env(:symphony_elixir, :memory_tracker_issues, [])

      trace_file = Path.join(test_root, "ssh.trace")
      fake_ssh = Path.join(test_root, "ssh")
      workspace_root = Path.join(test_root, "remote-workspaces")
      workspace = Path.join(workspace_root, "DEV-STALL")
      session_id = "droid-DEV-STALL-stall-timeout"
      log_path = Path.join([workspace, ".symphony", "droid", "DEV-STALL-#{session_id}.log"])
      pid_path = Path.rootname(log_path) <> ".pid"

      File.mkdir_p!(Path.dirname(pid_path))
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.delete_env("SYMPHONY_SSH_CONFIG")

      sentinel_pid = start_stubborn_process!(sentinel_pid_file, "symphony-unrelated-sentinel")
      assert_process_alive_eventually(sentinel_pid)

      {_, 0} =
        System.cmd("sh", [
          "-c",
          """
          sh -c 'trap "" HUP TERM
          (trap "" HUP TERM; while true; do sleep 1; done) &
          printf "%s\\n" "$!" > "$1"
          wait' droid-stall-parent "#{child_pid_file}" >/dev/null 2>&1 &
          printf "%s\\n" "$!" > "#{parent_pid_file}"
          """
        ])

      parent_pid = wait_for_pid_file!(parent_pid_file)
      child_pid = wait_for_pid_file!(child_pid_file)
      assert_process_alive_eventually(parent_pid)
      assert_process_alive_eventually(child_pid)

      File.write!(pid_path, "#{parent_pid}\n#{session_id}\n")

      File.write!(fake_ssh, """
      #!/bin/sh
      printf 'ARGV:%s\\n' "$*" >> "#{trace_file}"
      last_arg=""
      for arg do
        last_arg="$arg"
      done

      case "$last_arg" in
        *__SYMPHONY_DROID_REMOTE_CLEANUP__*)
          eval "$last_arg"
          exit $?
          ;;
      esac

      exit 0
      """)

      File.chmod!(fake_ssh, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        tracker_kind: "memory",
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        worker_ssh_hosts: ["gp-agent@localhost"],
        droid_command: "droid",
        droid_turn_timeout_ms: 60_000,
        droid_stall_timeout_ms: 50,
        max_retry_backoff_ms: 10_000,
        poll_interval_ms: 60_000
      )

      assert Config.settings!().droid.stall_timeout_ms == 50
      assert Config.settings!().droid.turn_timeout_ms == 60_000

      issue_id = "issue-droid-stall-cleanup"
      issue = %Issue{id: issue_id, identifier: "DEV-STALL", state: "In Progress", assigned_to_worker: true}
      orchestrator_name = Module.concat(__MODULE__, :DroidStallCleanupOrchestrator)
      {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

      on_exit(fn ->
        if Process.alive?(pid) do
          Process.exit(pid, :normal)
        end
      end)

      worker_pid =
        spawn(fn ->
          receive do
            :done -> :ok
          end
        end)

      on_exit(fn ->
        if Process.alive?(worker_pid) do
          Process.exit(worker_pid, :kill)
        end
      end)

      stale_activity_at = DateTime.add(DateTime.utc_now(), -5, :second)
      initial_state = :sys.get_state(pid)

      running_entry = %{
        pid: worker_pid,
        ref: make_ref(),
        identifier: issue.identifier,
        issue: issue,
        worker_host: "gp-agent@localhost",
        workspace_path: workspace,
        runtime_adapter: "droid",
        phase: "implementation",
        status: "running",
        session_id: session_id,
        last_codex_message: nil,
        last_codex_timestamp: stale_activity_at,
        last_codex_event: :session_started,
        codex_app_server_pid: nil,
        codex_input_tokens: 0,
        codex_output_tokens: 0,
        codex_total_tokens: 0,
        codex_last_reported_input_tokens: 0,
        codex_last_reported_output_tokens: 0,
        codex_last_reported_total_tokens: 0,
        model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
        log_path: log_path,
        exit_code: nil,
        duration_ms: nil,
        droid_command: "droid",
        droid_argv: [
          "exec",
          "--cwd",
          workspace,
          "--output-format",
          "json",
          "--model",
          "custom:CLIProxyAPI-Codex-GPT-5.5-0",
          "[prompt redacted]"
        ],
        execution_identity: %{
          whoami: "gp-agent",
          home: "/Users/gp-agent",
          pwd: workspace,
          gp_instance: "11",
          issue_identifier: "DEV-STALL",
          run_id: session_id,
          droid_path: "/Users/gp-agent/.local/bin/droid",
          process_owner: "gp-agent"
        },
        branch: "gp-agent/DEV-STALL",
        failure_reason: nil,
        timeout_reason: nil,
        turn_count: 1,
        retry_attempt: 1,
        started_at: stale_activity_at
      }

      :sys.replace_state(pid, fn _ ->
        %{
          initial_state
          | running: %{issue_id => running_entry},
            claimed: MapSet.put(initial_state.claimed, issue_id)
        }
      end)

      send(pid, :run_poll_cycle)

      snapshot =
        wait_for_snapshot(
          pid,
          fn
            %{retrying: [%{issue_id: ^issue_id, status: "timed_out"}]} -> true
            _ -> false
          end,
          1_000
        )

      refute Process.alive?(worker_pid)
      refute_process_alive_eventually(parent_pid)
      refute_process_alive_eventually(child_pid)
      assert process_alive?(sentinel_pid)
      refute File.exists?(pid_path)

      trace = File.read!(trace_file)
      assert trace =~ "gp-agent@localhost bash -lc"
      assert trace =~ "__SYMPHONY_DROID_REMOTE_CLEANUP__"
      assert trace =~ pid_path

      assert [
               %{
                 issue_id: ^issue_id,
                 attempt: 2,
                 identifier: "DEV-STALL",
                 status: "timed_out",
                 error: "stalled for " <> _,
                 timeout_reason: "stalled for " <> _,
                 duration_ms: duration_ms,
                 runtime_adapter: "droid",
                 worker_host: "gp-agent@localhost",
                 workspace_path: ^workspace,
                 model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                 log_path: ^log_path,
                 session_id: ^session_id,
                 droid_command: "droid",
                 droid_argv: ["exec", "--cwd", ^workspace, "--output-format", "json" | _],
                 execution_identity: %{whoami: "gp-agent", issue_identifier: "DEV-STALL"},
                 branch: "gp-agent/DEV-STALL",
                 failure_reason: nil
               }
             ] = snapshot.retrying

      assert is_integer(duration_ms)
      assert duration_ms >= 50
    after
      cleanup_pid_file(sentinel_pid_file)
      cleanup_pid_file(child_pid_file)
      cleanup_pid_file(parent_pid_file)
      File.rm_rf(test_root)
    end
  end

  test "status dashboard renders offline marker to terminal" do
    rendered =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok = StatusDashboard.render_offline_status()
      end)

    assert rendered =~ "app_status=offline"
    refute rendered =~ "Timestamp:"
  end

  test "status dashboard renders linear project link in header" do
    snapshot_data =
      {:ok,
       %{
         running: [],
         retrying: [],
         codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
         rate_limits: nil
       }}

    rendered = StatusDashboard.format_snapshot_content_for_test(snapshot_data, 0.0)

    assert rendered =~ "https://linear.app/project/project/issues"
    refute rendered =~ "Dashboard:"
  end

  test "status dashboard renders dashboard url on its own line when server port is configured" do
    previous_port_override = Application.get_env(:symphony_elixir, :server_port_override)

    on_exit(fn ->
      if is_nil(previous_port_override) do
        Application.delete_env(:symphony_elixir, :server_port_override)
      else
        Application.put_env(:symphony_elixir, :server_port_override, previous_port_override)
      end
    end)

    Application.put_env(:symphony_elixir, :server_port_override, 4000)

    snapshot_data =
      {:ok,
       %{
         running: [],
         retrying: [],
         codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
         rate_limits: nil
       }}

    rendered = StatusDashboard.format_snapshot_content_for_test(snapshot_data, 0.0)

    assert rendered =~ "│ Project:"
    assert rendered =~ "https://linear.app/project/project/issues"
    assert rendered =~ "│ Dashboard:"
    assert rendered =~ "http://127.0.0.1:4000/"
  end

  test "status dashboard prefers the bound server port and normalizes wildcard hosts" do
    assert StatusDashboard.dashboard_url_for_test("0.0.0.0", 0, 43_123) ==
             "http://127.0.0.1:43123/"

    assert StatusDashboard.dashboard_url_for_test("::1", 4000, nil) ==
             "http://[::1]:4000/"
  end

  test "status dashboard renders next refresh countdown and checking marker" do
    waiting_snapshot =
      {:ok,
       %{
         running: [],
         retrying: [],
         codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
         rate_limits: nil,
         polling: %{checking?: false, next_poll_in_ms: 2_000, poll_interval_ms: 30_000}
       }}

    waiting_rendered = StatusDashboard.format_snapshot_content_for_test(waiting_snapshot, 0.0)
    assert waiting_rendered =~ "Next refresh:"
    assert waiting_rendered =~ "2s"

    checking_snapshot =
      {:ok,
       %{
         running: [],
         retrying: [],
         codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
         rate_limits: nil,
         polling: %{checking?: true, next_poll_in_ms: nil, poll_interval_ms: 30_000}
       }}

    checking_rendered = StatusDashboard.format_snapshot_content_for_test(checking_snapshot, 0.0)
    assert checking_rendered =~ "checking now…"
  end

  test "status dashboard adds a spacer line before backoff queue when no agents are active" do
    snapshot_data =
      {:ok,
       %{
         running: [],
         retrying: [],
         codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
         rate_limits: nil
       }}

    rendered = StatusDashboard.format_snapshot_content_for_test(snapshot_data, 0.0)
    plain = Regex.replace(~r/\e\[[0-9;]*m/, rendered, "")

    assert plain =~ ~r/No active agents\r?\n│\s*\r?\n├─ Backoff queue/
  end

  test "status dashboard adds a spacer line before backoff queue when agents are active" do
    snapshot_data =
      {:ok,
       %{
         running: [
           %{
             identifier: "MT-777",
             state: "running",
             session_id: "thread-1234567890",
             codex_app_server_pid: "4242",
             codex_total_tokens: 3_200,
             runtime_seconds: 75,
             turn_count: 7,
             last_codex_event: "turn_completed",
             last_codex_message: %{
               event: :notification,
               message: %{
                 "method" => "turn/completed",
                 "params" => %{"turn" => %{"status" => "completed"}}
               }
             }
           }
         ],
         retrying: [],
         codex_totals: %{
           input_tokens: 90,
           output_tokens: 12,
           total_tokens: 102,
           seconds_running: 75
         },
         rate_limits: nil
       }}

    rendered = StatusDashboard.format_snapshot_content_for_test(snapshot_data, 0.0)
    plain = Regex.replace(~r/\e\[[0-9;]*m/, rendered, "")

    assert plain =~ ~r/MT-777.*\r?\n│\s*\r?\n├─ Backoff queue/s
  end

  test "status dashboard renders an unstyled closing corner when the retry queue is empty" do
    snapshot_data =
      {:ok,
       %{
         running: [],
         retrying: [],
         codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
         rate_limits: nil
       }}

    rendered = StatusDashboard.format_snapshot_content_for_test(snapshot_data, 0.0)

    assert rendered |> String.split("\n") |> List.last() == "╰─"
  end

  test "status dashboard coalesces rapid updates to one render per interval" do
    dashboard_name = Module.concat(__MODULE__, :RenderDashboard)
    parent = self()
    orchestrator_pid = Process.whereis(SymphonyElixir.Orchestrator)

    on_exit(fn ->
      if is_nil(Process.whereis(SymphonyElixir.Orchestrator)) do
        case Supervisor.restart_child(SymphonyElixir.Supervisor, SymphonyElixir.Orchestrator) do
          {:ok, _pid} -> :ok
          {:error, {:already_started, _pid}} -> :ok
        end
      end
    end)

    if is_pid(orchestrator_pid) do
      assert :ok = Supervisor.terminate_child(SymphonyElixir.Supervisor, SymphonyElixir.Orchestrator)
    end

    {:ok, pid} =
      StatusDashboard.start_link(
        name: dashboard_name,
        enabled: true,
        refresh_ms: 60_000,
        render_interval_ms: 16,
        render_fun: fn content ->
          send(parent, {:render, System.monotonic_time(:millisecond), content})
        end
      )

    on_exit(fn ->
      if Process.alive?(pid) do
        Process.exit(pid, :normal)
      end
    end)

    StatusDashboard.notify_update(dashboard_name)
    assert_receive {:render, first_render_ms, _content}, 200

    :sys.replace_state(pid, fn state ->
      %{state | last_snapshot_fingerprint: :force_next_change, last_rendered_content: nil}
    end)

    StatusDashboard.notify_update(dashboard_name)
    StatusDashboard.notify_update(dashboard_name)

    assert_receive {:render, second_render_ms, _content}, 200
    assert second_render_ms > first_render_ms
    refute_receive {:render, _third_render_ms, _content}, 60
  end

  test "status dashboard computes rolling 5-second token throughput" do
    assert StatusDashboard.rolling_tps([], 10_000, 0) == 0.0

    assert StatusDashboard.rolling_tps([{9_000, 20}], 10_000, 40) == 20.0

    # sample older than 5s is dropped from the window
    assert StatusDashboard.rolling_tps([{4_900, 10}], 10_000, 90) == 0.0

    tps =
      StatusDashboard.rolling_tps(
        [{9_500, 10}, {9_000, 40}, {8_000, 80}],
        10_000,
        95
      )

    assert tps == 7.5
  end

  test "status dashboard throttles tps updates to once per second" do
    {first_second, first_tps} =
      StatusDashboard.throttled_tps(nil, nil, 10_000, [{9_000, 20}], 40)

    {same_second, same_tps} =
      StatusDashboard.throttled_tps(first_second, first_tps, 10_500, [{9_000, 20}], 200)

    assert same_second == first_second
    assert same_tps == first_tps

    {next_second, next_tps} =
      StatusDashboard.throttled_tps(same_second, same_tps, 11_000, [{10_500, 200}], 260)

    assert next_second == 11
    refute next_tps == same_tps
  end

  test "status dashboard formats timestamps at second precision" do
    dt = ~U[2026-02-15 21:36:38.987654Z]
    assert StatusDashboard.format_timestamp_for_test(dt) == "2026-02-15 21:36:38Z"
  end

  test "status dashboard renders 10-minute TPS graph snapshot for steady throughput" do
    now_ms = 600_000
    current_tokens = 6_000

    samples =
      for timestamp <- 575_000..0//-25_000 do
        {timestamp, div(timestamp, 100)}
      end

    assert StatusDashboard.tps_graph_for_test(samples, now_ms, current_tokens) ==
             "████████████████████████"
  end

  test "status dashboard renders 10-minute TPS graph snapshot for ramping throughput" do
    now_ms = 600_000

    rates_per_bucket =
      1..24
      |> Enum.map(&(&1 * 2))

    {current_tokens, samples} = graph_samples_from_rates(rates_per_bucket)

    assert StatusDashboard.tps_graph_for_test(samples, now_ms, current_tokens) ==
             "▁▂▂▂▃▃▃▃▄▄▄▅▅▅▆▆▆▆▇▇▇██▅"
  end

  test "status dashboard keeps historical TPS bars stable within the active bucket" do
    now_ms = 600_000
    current_tokens = 74_400
    next_current_tokens = current_tokens + 120
    samples = graph_samples_for_stability_test(now_ms)

    graph_at_now = StatusDashboard.tps_graph_for_test(samples, now_ms, current_tokens)

    graph_next_second =
      StatusDashboard.tps_graph_for_test(samples, now_ms + 1_000, next_current_tokens)

    historical_changes =
      graph_at_now
      |> String.graphemes()
      |> Enum.zip(String.graphemes(graph_next_second))
      |> Enum.take(23)
      |> Enum.count(fn {left, right} -> left != right end)

    assert historical_changes == 0
  end

  test "application configures a rotating file logger handler" do
    assert {:ok, handler_config} = :logger.get_handler_config(:symphony_disk_log)
    assert handler_config.module == :logger_disk_log_h

    disk_config = handler_config.config
    assert disk_config.type == :wrap
    assert is_list(disk_config.file)
    assert disk_config.max_no_bytes > 0
    assert disk_config.max_no_files > 0
  end

  test "status dashboard renders last codex message in EVENT column" do
    row =
      StatusDashboard.format_running_summary_for_test(%{
        identifier: "MT-233",
        state: "running",
        session_id: "thread-1234567890",
        codex_app_server_pid: "4242",
        codex_total_tokens: 12,
        runtime_seconds: 15,
        last_codex_event: :notification,
        last_codex_message: %{
          event: :notification,
          message: %{
            "method" => "turn/completed",
            "params" => %{"turn" => %{"status" => "completed"}}
          }
        }
      })

    plain = Regex.replace(~r/\e\[[\\d;]*m/, row, "")

    assert plain =~ "turn completed (completed)"
    assert (String.split(plain, "turn completed (completed)") |> length()) - 1 == 1
    refute plain =~ " notification "
  end

  test "status dashboard strips ANSI and control bytes from last codex message" do
    payload =
      "cmd: " <>
        <<27>> <>
        "[31mRED" <>
        <<27>> <>
        "[0m" <>
        <<0>> <>
        " after\nline"

    row =
      StatusDashboard.format_running_summary_for_test(%{
        identifier: "MT-898",
        state: "running",
        session_id: "thread-1234567890",
        codex_app_server_pid: "4242",
        codex_total_tokens: 12,
        runtime_seconds: 15,
        last_codex_event: :notification,
        last_codex_message: payload
      })

    plain = Regex.replace(~r/\e\[[0-9;]*m/, row, "")

    assert plain =~ "cmd: RED after line"
    refute plain =~ <<27>>
    refute plain =~ <<0>>
  end

  test "status dashboard expands running row to requested terminal width" do
    terminal_columns = 140

    row =
      StatusDashboard.format_running_summary_for_test(
        %{
          identifier: "MT-598",
          state: "running",
          session_id: "thread-1234567890",
          codex_app_server_pid: "4242",
          codex_total_tokens: 123,
          runtime_seconds: 15,
          last_codex_event: :notification,
          last_codex_message: %{
            event: :notification,
            message: %{
              "method" => "turn/completed",
              "params" => %{"turn" => %{"status" => "completed"}}
            }
          }
        },
        terminal_columns
      )

    plain = Regex.replace(~r/\e\[[\d;]*m/, row, "")

    assert String.length(plain) == terminal_columns
    assert plain =~ "turn completed (completed)"
  end

  test "status dashboard humanizes full codex app-server event set" do
    event_cases = [
      {"turn/started", %{"params" => %{"turn" => %{"id" => "turn-1"}}}, "turn started"},
      {"turn/completed", %{"params" => %{"turn" => %{"status" => "completed"}}}, "turn completed"},
      {"turn/diff/updated", %{"params" => %{"diff" => "line1\nline2"}}, "turn diff updated"},
      {"turn/plan/updated", %{"params" => %{"plan" => [%{"step" => "a"}, %{"step" => "b"}]}}, "plan updated"},
      {"thread/tokenUsage/updated",
       %{
         "params" => %{
           "usage" => %{"input_tokens" => 8, "output_tokens" => 3, "total_tokens" => 11}
         }
       }, "thread token usage updated"},
      {"item/started",
       %{
         "params" => %{
           "item" => %{
             "id" => "item-1234567890abcdef",
             "type" => "commandExecution",
             "status" => "running"
           }
         }
       }, "item started: command execution"},
      {"item/completed", %{"params" => %{"item" => %{"type" => "fileChange", "status" => "completed"}}}, "item completed: file change"},
      {"item/agentMessage/delta", %{"params" => %{"delta" => "hello"}}, "agent message streaming"},
      {"item/plan/delta", %{"params" => %{"delta" => "step"}}, "plan streaming"},
      {"item/reasoning/summaryTextDelta", %{"params" => %{"summaryText" => "thinking"}}, "reasoning summary streaming"},
      {"item/reasoning/summaryPartAdded", %{"params" => %{"summaryText" => "section"}}, "reasoning summary section added"},
      {"item/reasoning/textDelta", %{"params" => %{"textDelta" => "reason"}}, "reasoning text streaming"},
      {"item/commandExecution/outputDelta", %{"params" => %{"outputDelta" => "ok"}}, "command output streaming"},
      {"item/fileChange/outputDelta", %{"params" => %{"outputDelta" => "changed"}}, "file change output streaming"},
      {"item/commandExecution/requestApproval", %{"params" => %{"parsedCmd" => "git status"}}, "command approval requested (git status)"},
      {"item/fileChange/requestApproval", %{"params" => %{"fileChangeCount" => 2}}, "file change approval requested (2 files)"},
      {"item/tool/call", %{"params" => %{"tool" => "linear_graphql"}}, "dynamic tool call requested (linear_graphql)"},
      {"item/tool/requestUserInput", %{"params" => %{"question" => "Continue?"}}, "tool requires user input: Continue?"}
    ]

    Enum.each(event_cases, fn {method, payload, expected_fragment} ->
      message = Map.put(payload, "method", method)

      humanized =
        StatusDashboard.humanize_codex_message(%{event: :notification, message: message})

      assert humanized =~ expected_fragment
    end)
  end

  test "status dashboard humanizes dynamic tool wrapper events" do
    completed = %{
      event: :tool_call_completed,
      message: %{
        payload: %{"method" => "item/tool/call", "params" => %{"name" => "linear_graphql"}}
      }
    }

    failed = %{
      event: :tool_call_failed,
      message: %{
        payload: %{"method" => "item/tool/call", "params" => %{"tool" => "linear_graphql"}}
      }
    }

    unsupported = %{
      event: :unsupported_tool_call,
      message: %{
        payload: %{"method" => "item/tool/call", "params" => %{"tool" => "unknown_tool"}}
      }
    }

    assert StatusDashboard.humanize_codex_message(completed) =~
             "dynamic tool call completed (linear_graphql)"

    assert StatusDashboard.humanize_codex_message(failed) =~
             "dynamic tool call failed (linear_graphql)"

    assert StatusDashboard.humanize_codex_message(unsupported) =~
             "unsupported dynamic tool call rejected (unknown_tool)"
  end

  test "status dashboard unwraps nested codex payload envelopes" do
    wrapped = %{
      event: :notification,
      message: %{
        payload: %{
          "method" => "turn/completed",
          "params" => %{
            "turn" => %{"status" => "completed"},
            "usage" => %{"input_tokens" => "10", "output_tokens" => 2, "total_tokens" => 12}
          }
        },
        raw: "{\"method\":\"turn/completed\"}"
      }
    }

    assert StatusDashboard.humanize_codex_message(wrapped) =~ "turn completed"
    assert StatusDashboard.humanize_codex_message(wrapped) =~ "in 10"
  end

  test "status dashboard uses shell command line as exec command status text" do
    message = %{
      event: :notification,
      message: %{
        "method" => "codex/event/exec_command_begin",
        "params" => %{"msg" => %{"command" => "git status --short"}}
      }
    }

    assert StatusDashboard.humanize_codex_message(message) == "git status --short"
  end

  test "status dashboard formats auto-approval updates from codex" do
    message = %{
      event: :approval_auto_approved,
      message: %{
        payload: %{
          "method" => "item/commandExecution/requestApproval",
          "params" => %{"parsedCmd" => "mix test"}
        },
        decision: "acceptForSession"
      }
    }

    humanized = StatusDashboard.humanize_codex_message(message)
    assert humanized =~ "command approval requested"
    assert humanized =~ "auto-approved"
  end

  test "status dashboard formats auto-answered tool input updates from codex" do
    message = %{
      event: :tool_input_auto_answered,
      message: %{
        payload: %{
          "method" => "item/tool/requestUserInput",
          "params" => %{"question" => "Continue?"}
        },
        answer: "This is a non-interactive session. Operator input is unavailable."
      }
    }

    humanized = StatusDashboard.humanize_codex_message(message)
    assert humanized =~ "tool requires user input"
    assert humanized =~ "auto-answered"
  end

  test "status dashboard enriches wrapper reasoning and message streaming events with payload context" do
    reasoning_message = %{
      event: :notification,
      message: %{
        "method" => "codex/event/agent_reasoning",
        "params" => %{
          "msg" => %{
            "payload" => %{"summaryText" => "compare retry paths for Linear polling"}
          }
        }
      }
    }

    message_delta = %{
      event: :notification,
      message: %{
        "method" => "codex/event/agent_message_delta",
        "params" => %{
          "msg" => %{
            "payload" => %{"delta" => "writing workpad reconciliation update"}
          }
        }
      }
    }

    fallback_reasoning = %{
      event: :notification,
      message: %{
        "method" => "codex/event/agent_reasoning",
        "params" => %{"msg" => %{"payload" => %{}}}
      }
    }

    assert StatusDashboard.humanize_codex_message(reasoning_message) =~
             "reasoning update: compare retry paths for Linear polling"

    assert StatusDashboard.humanize_codex_message(message_delta) =~
             "agent message streaming: writing workpad reconciliation update"

    assert StatusDashboard.humanize_codex_message(fallback_reasoning) == "reasoning update"
  end

  test "application stop renders offline status" do
    rendered =
      ExUnit.CaptureIO.capture_io(fn ->
        assert :ok = SymphonyElixir.Application.stop(:normal)
      end)

    assert rendered =~ "app_status=offline"
    refute rendered =~ "Timestamp:"
  end

  defp wait_for_snapshot(pid, predicate, timeout_ms \\ 200) when is_function(predicate, 1) do
    deadline_ms = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_for_snapshot(pid, predicate, deadline_ms)
  end

  defp startup_invalid_runtime_cases do
    [
      {"missing_workflow",
       fn _fake_runtime ->
         File.rm(Workflow.workflow_file_path())
       end, "Missing WORKFLOW.md"},
      {"unreadable_workflow",
       fn _fake_runtime ->
         File.write!(Workflow.workflow_file_path(), "---\nruntime:\n  adapter: codex\n---\nUnreadable workflow.\n")
         File.chmod!(Workflow.workflow_file_path(), 0o000)
       end, "Missing WORKFLOW.md"},
      {"malformed_workflow",
       fn _fake_runtime ->
         write_raw_workflow!("""
         ---
         runtime: [
         ---
         Malformed workflow.
         """)
       end, "Failed to parse WORKFLOW.md"},
      {"non_map_workflow",
       fn _fake_runtime ->
         write_raw_workflow!("""
         ---
         - runtime
         ---
         Non-map workflow.
         """)
       end, "workflow front matter must decode to a map"},
      {"missing_runtime",
       fn _fake_runtime ->
         write_raw_workflow!("""
         ---
         tracker:
           kind: memory
         polling:
           interval_ms: 60000
         ---
         Missing runtime configuration.
         """)
       end, "runtime.adapter"},
      {"malformed_runtime",
       fn fake_runtime ->
         write_raw_workflow!("""
         ---
         tracker:
           kind: memory
         polling:
           interval_ms: 60000
         runtime: codex
         codex:
           command: #{yaml_string("#{fake_runtime} app-server")}
         droid:
           command: #{yaml_string(fake_runtime)}
           model: "custom:CLIProxyAPI-Codex-GPT-5.5-0"
         ---
         Malformed runtime configuration.
         """)
       end, "runtime"},
      {"unsupported_runtime",
       fn fake_runtime ->
         write_workflow_file!(Workflow.workflow_file_path(),
           tracker_kind: "memory",
           runtime_adapter: "unsupported-runtime",
           codex_command: "#{fake_runtime} app-server",
           droid_command: fake_runtime,
           poll_interval_ms: 60_000
         )
       end, "runtime.adapter"},
      {"invalid_droid_model",
       fn fake_runtime ->
         write_workflow_file!(Workflow.workflow_file_path(),
           tracker_kind: "memory",
           runtime_adapter: "droid",
           droid_model: "gpt-5",
           codex_command: "#{fake_runtime} app-server",
           droid_command: fake_runtime,
           poll_interval_ms: 60_000
         )
       end, "droid.model"}
    ]
  end

  defp write_fake_runtime!(trace_file) do
    fake_runtime =
      Path.join(
        System.tmp_dir!(),
        "symphony-fake-runtime-#{System.unique_integer([:positive])}"
      )

    File.write!(fake_runtime, """
    #!/bin/sh
    printf 'unexpected runtime spawn: %s\\n' "$*" >> #{yaml_string(trace_file)}
    exit 42
    """)

    File.chmod!(fake_runtime, 0o755)
    fake_runtime
  end

  defp write_raw_workflow!(contents) when is_binary(contents) do
    File.write!(Workflow.workflow_file_path(), contents)

    if Process.whereis(WorkflowStore) do
      case WorkflowStore.force_reload() do
        :ok -> :ok
        {:error, _reason} -> :ok
      end
    end

    :ok
  end

  defp yaml_string(value) when is_binary(value) do
    "\"" <> String.replace(value, "\"", "\\\"") <> "\""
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

  defp wait_for_bound_port(attempts \\ 20)

  defp wait_for_bound_port(attempts) when attempts > 0 do
    case HttpServer.bound_port() do
      port when is_integer(port) ->
        port

      _ ->
        Process.sleep(25)
        wait_for_bound_port(attempts - 1)
    end
  end

  defp wait_for_bound_port(0), do: flunk("HTTP server did not bind a port")

  defp start_stubborn_process!(pid_file, process_name) do
    {pid, 0} =
      System.cmd("sh", [
        "-c",
        """
        sh -c 'trap "" HUP TERM
        while true; do sleep 1; done' #{process_name} >/dev/null 2>&1 &
        pid="$!"
        printf "%s\\n" "$pid" > "#{pid_file}"
        printf "%s\\n" "$pid"
        """
      ])

    pid = String.trim(pid)
    assert pid =~ ~r/^\d+$/
    pid
  end

  defp wait_for_pid_file!(path, attempts \\ 20)

  defp wait_for_pid_file!(path, attempts) when attempts > 0 do
    case File.read(path) do
      {:ok, contents} ->
        contents
        |> String.trim()
        |> tap(fn pid -> assert pid =~ ~r/^\d+$/ end)

      {:error, _reason} ->
        Process.sleep(25)
        wait_for_pid_file!(path, attempts - 1)
    end
  end

  defp wait_for_pid_file!(path, 0), do: flunk("pid file was not written: #{path}")

  defp refute_process_alive_eventually(pid, attempts \\ 20)

  defp refute_process_alive_eventually(pid, attempts) when attempts > 0 do
    if process_alive?(pid) do
      Process.sleep(25)
      refute_process_alive_eventually(pid, attempts - 1)
    else
      refute process_alive?(pid)
    end
  end

  defp refute_process_alive_eventually(pid, 0), do: refute(process_alive?(pid), "expected pid #{pid} to be stopped")

  defp assert_process_alive_eventually(pid, attempts \\ 20)

  defp assert_process_alive_eventually(pid, attempts) when attempts > 0 do
    if process_alive?(pid) do
      assert process_alive?(pid)
    else
      Process.sleep(25)
      assert_process_alive_eventually(pid, attempts - 1)
    end
  end

  defp assert_process_alive_eventually(pid, 0), do: assert(process_alive?(pid), "expected pid #{pid} to be alive")

  defp process_alive?(pid) when is_binary(pid) do
    case System.cmd("kill", ["-0", pid], stderr_to_stdout: true) do
      {_output, 0} -> true
      {_output, _status} -> false
    end
  end

  defp cleanup_pid_file(path) do
    case File.read(path) do
      {:ok, contents} ->
        contents
        |> String.trim()
        |> kill_pid()

      {:error, _reason} ->
        :ok
    end
  end

  defp kill_pid(pid) when is_binary(pid) do
    if pid =~ ~r/^\d+$/ and process_alive?(pid) do
      System.cmd("kill", ["-KILL", pid], stderr_to_stdout: true)
    end

    :ok
  end

  defp do_wait_for_snapshot(pid, predicate, deadline_ms) do
    snapshot = GenServer.call(pid, :snapshot)

    if predicate.(snapshot) do
      snapshot
    else
      if System.monotonic_time(:millisecond) >= deadline_ms do
        flunk("timed out waiting for orchestrator snapshot state: #{inspect(snapshot)}")
      else
        Process.sleep(5)
        do_wait_for_snapshot(pid, predicate, deadline_ms)
      end
    end
  end

  defp graph_samples_from_rates(rates_per_bucket) do
    bucket_ms = 25_000

    {timestamp, tokens, samples} =
      Enum.reduce(rates_per_bucket, {0, 0, []}, fn rate, {timestamp, tokens, acc} ->
        next_timestamp = timestamp + bucket_ms
        next_tokens = tokens + trunc(rate * bucket_ms / 1000)
        {next_timestamp, next_tokens, [{timestamp, tokens} | acc]}
      end)

    {tokens, [{timestamp, tokens} | samples]}
  end

  defp graph_samples_for_stability_test(now_ms) do
    rates_per_bucket = Enum.map(1..24, &(&1 * 5))
    bucket_ms = 25_000

    rate_for_timestamp = fn timestamp ->
      bucket_idx = min(div(max(timestamp, 0), bucket_ms), 23)
      Enum.at(rates_per_bucket, bucket_idx, 0)
    end

    0..(now_ms - 1_000)//1_000
    |> Enum.reduce({0, []}, fn timestamp, {tokens, acc} ->
      next_tokens = tokens + rate_for_timestamp.(timestamp)
      {next_tokens, [{timestamp, next_tokens} | acc]}
    end)
    |> elem(1)
  end
end

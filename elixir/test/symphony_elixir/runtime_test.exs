defmodule SymphonyElixir.RuntimeTest do
  use SymphonyElixir.TestSupport

  alias SymphonyElixir.Runtime
  alias SymphonyElixirWeb.Presenter

  test "runtime config selects codex and droid adapters explicitly" do
    write_workflow_file!(Workflow.workflow_file_path(), runtime_adapter: "codex")

    assert Config.settings!().runtime.adapter == "codex"
    assert Runtime.adapter_module() == SymphonyElixir.Runtime.Codex
    assert :ok = Config.validate!()

    write_workflow_file!(Workflow.workflow_file_path(), runtime_adapter: "droid")

    assert Config.settings!().runtime.adapter == "droid"
    assert Runtime.adapter_module() == SymphonyElixir.Runtime.Droid
    assert :ok = Config.validate!()
  end

  test "runtime config accepts legacy codex block without requiring droid settings" do
    raw_workflow = """
    ---
    tracker:
      kind: linear
      api_key: token
      project_slug: project
    codex:
      command: codex app-server
    ---
    Legacy Codex workflow.
    """

    write_raw_workflow!(raw_workflow)

    assert :ok = Config.validate!()
    assert Config.settings!().runtime.adapter == "codex"
    assert Config.settings!().codex.command == "codex app-server"
  end

  test "missing malformed and unsupported runtime config fail closed" do
    raw_missing_runtime = """
    ---
    tracker:
      kind: linear
      api_key: token
      project_slug: project
    ---
    Missing runtime configuration.
    """

    write_raw_workflow!(raw_missing_runtime)

    assert {:error, {:invalid_workflow_config, missing_message}} = Config.validate!()
    assert missing_message =~ "runtime.adapter"

    write_workflow_file!(Workflow.workflow_file_path(), runtime_adapter: "claude")

    assert {:error, {:invalid_workflow_config, unsupported_message}} = Config.validate!()
    assert unsupported_message =~ "runtime.adapter"

    write_workflow_file!(Workflow.workflow_file_path(), runtime_adapter: nil)

    assert {:error, {:invalid_workflow_config, empty_message}} = Config.validate!()
    assert empty_message =~ "runtime.adapter"

    raw_malformed_runtime = """
    ---
    runtime: codex
    tracker:
      kind: linear
      api_key: token
      project_slug: project
    codex:
      command: codex app-server
    ---
    Malformed runtime configuration.
    """

    write_raw_workflow!(raw_malformed_runtime)

    assert {:error, {:invalid_workflow_config, malformed_message}} = Config.validate!()
    assert malformed_message =~ "runtime"
  end

  test "agent runner routes codex workflows through the codex adapter" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-codex-#{System.unique_integer([:positive])}"
      )

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-CODEX")
      codex_binary = Path.join(test_root, "fake-codex")
      trace_file = Path.join(test_root, "codex.trace")

      File.mkdir_p!(workspace)

      File.write!(codex_binary, """
      #!/bin/sh
      trace_file="#{trace_file}"
      count=0
      printf 'ARGV:%s\\n' "$*" >> "$trace_file"
      printf 'CWD:%s\\n' "$PWD" >> "$trace_file"

      while IFS= read -r line; do
        count=$((count + 1))
        case "$count" in
          1)
            printf '%s\\n' '{"id":1,"result":{}}'
            ;;
          2)
            ;;
          3)
            printf '%s\\n' '{"id":2,"result":{"thread":{"id":"thread-runtime"}}}'
            ;;
          4)
            printf '%s\\n' '{"id":3,"result":{"turn":{"id":"turn-runtime"}}}'
            printf '%s\\n' '{"method":"turn/completed"}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(codex_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "codex",
        workspace_root: workspace_root,
        codex_command: "#{codex_binary} app-server"
      )

      issue = %Issue{
        id: "issue-runtime-codex",
        identifier: "MT-CODEX",
        title: "Runtime Codex",
        description: "Use Codex adapter",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert :ok =
               AgentRunner.run(
                 issue,
                 self(),
                 issue_state_fetcher: fn [_issue_id] -> {:ok, [%{issue | state: "Done"}]} end
               )

      assert_receive {:codex_worker_update, "issue-runtime-codex",
                      %{
                        event: :session_started,
                        runtime_adapter: "codex",
                        session_id: "thread-runtime-turn-runtime"
                      }},
                     500

      trace = File.read!(trace_file)
      assert trace =~ "ARGV:app-server"
      assert {:ok, canonical_workspace} = SymphonyElixir.PathSafety.canonicalize(workspace)
      assert trace =~ "CWD:#{canonical_workspace}"
    after
      File.rm_rf(test_root)
    end
  end

  test "agent runner routes droid workflows through the droid adapter without starting codex" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-#{System.unique_integer([:positive])}"
      )

    try do
      workspace_root = Path.join(test_root, "workspaces")
      codex_binary = Path.join(test_root, "fake-codex")
      trace_file = Path.join(test_root, "codex-should-not-run.trace")

      File.mkdir_p!(workspace_root)

      File.write!(codex_binary, """
      #!/bin/sh
      printf 'unexpected codex launch\\n' >> "#{trace_file}"
      exit 99
      """)

      File.chmod!(codex_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        codex_command: "#{codex_binary} app-server"
      )

      issue = %Issue{
        id: "issue-runtime-droid",
        identifier: "MT-DROID",
        title: "Runtime Droid",
        description: "Use Droid adapter",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert_raise RuntimeError, ~r/droid_runtime_not_implemented/, fn ->
        AgentRunner.run(issue, self())
      end

      assert_receive {:codex_worker_update, "issue-runtime-droid",
                      %{
                        event: :session_started,
                        runtime_adapter: "droid",
                        session_id: session_id
                      }},
                     500

      assert String.starts_with?(session_id, "droid-MT-DROID-")
      refute File.exists?(trace_file)
    after
      File.rm_rf(test_root)
    end
  end

  test "state payload exposes the same lifecycle field set for codex and droid runs" do
    write_workflow_file!(Workflow.workflow_file_path(),
      tracker_kind: "memory",
      runtime_adapter: "codex",
      poll_interval_ms: 60_000
    )

    Application.put_env(:symphony_elixir, :memory_tracker_issues, [])

    orchestrator_name = Module.concat(__MODULE__, :RuntimeFieldSetOrchestrator)
    {:ok, pid} = Orchestrator.start_link(name: orchestrator_name)

    on_exit(fn ->
      if Process.alive?(pid), do: Process.exit(pid, :normal)
    end)

    started_at = DateTime.utc_now()
    last_event_at = DateTime.utc_now()

    running_entry = fn issue_id, identifier, adapter ->
      %{
        pid: self(),
        ref: nil,
        identifier: identifier,
        issue: %Issue{id: issue_id, identifier: identifier, state: "In Progress"},
        runtime_adapter: adapter,
        worker_host: "worker-01",
        workspace_path: "/tmp/#{identifier}",
        session_id: "#{adapter}-session",
        codex_app_server_pid: nil,
        codex_input_tokens: 0,
        codex_output_tokens: 0,
        codex_total_tokens: 0,
        codex_last_reported_input_tokens: 0,
        codex_last_reported_output_tokens: 0,
        codex_last_reported_total_tokens: 0,
        last_codex_message: %{event: :session_started},
        last_codex_timestamp: last_event_at,
        last_codex_event: :session_started,
        turn_count: 1,
        retry_attempt: 0,
        started_at: started_at
      }
    end

    :sys.replace_state(pid, fn state ->
      %{
        state
        | running: %{
            "issue-codex" => running_entry.("issue-codex", "MT-CODEX", "codex"),
            "issue-droid" => running_entry.("issue-droid", "MT-DROID", "droid")
          },
          claimed: MapSet.new(["issue-codex", "issue-droid"]),
          retry_attempts: %{}
      }
    end)

    payload = Presenter.state_payload(orchestrator_name, 5_000)
    running = Enum.sort_by(payload.running, & &1.issue_identifier)

    assert [codex_payload, droid_payload] = running
    assert codex_payload.runtime_adapter == "codex"
    assert droid_payload.runtime_adapter == "droid"
    assert MapSet.new(Map.keys(codex_payload)) == MapSet.new(Map.keys(droid_payload))

    for entry <- running do
      assert Map.has_key?(entry, :issue_identifier)
      assert Map.has_key?(entry, :workspace_path)
      assert Map.has_key?(entry, :session_id)
      assert Map.has_key?(entry, :turn_count)
      assert Map.has_key?(entry, :started_at)
      assert Map.has_key?(entry, :last_event_at)
      assert Map.has_key?(entry, :last_event)
    end
  end

  defp write_raw_workflow!(contents) when is_binary(contents) do
    File.write!(Workflow.workflow_file_path(), contents)

    if Process.whereis(SymphonyElixir.WorkflowStore) do
      SymphonyElixir.WorkflowStore.force_reload()
    end
  end
end

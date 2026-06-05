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

  test "agent runner routes droid workflows through droid exec without starting codex" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")

    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      codex_binary = Path.join(test_root, "fake-codex")
      trace_file = Path.join(test_root, "codex-should-not-run.trace")
      droid_trace_file = Path.join(test_root, "droid.trace")
      droid_binary = Path.join(test_root, "droid")

      File.mkdir_p!(workspace_root)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(codex_binary, """
      #!/bin/sh
      printf 'unexpected codex launch\\n' >> "#{trace_file}"
      exit 99
      """)

      File.chmod!(codex_binary, 0o755)

      File.write!(droid_binary, """
      #!/bin/sh
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"
      printf 'CWD:%s\\n' "$PWD" >> "#{droid_trace_file}"
      printf 'GP_INSTANCE:%s\\n' "${GP_INSTANCE:-}" >> "#{droid_trace_file}"
      printf 'SYMPHONY_ISSUE_IDENTIFIER:%s\\n' "${SYMPHONY_ISSUE_IDENTIFIER:-}" >> "#{droid_trace_file}"
      printf '%s\\n' '{"session_id":"droid-json-session","model_id":"custom:CLIProxyAPI-Codex-GPT-5.5-0","status":"completed","summary":"Droid completed","usage":{"input_tokens":4,"output_tokens":5,"total_tokens":9},"result":{"ok":true}}'
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        codex_command: "#{codex_binary} app-server",
        droid_command: "droid",
        droid_auto: "medium"
      )

      issue = %Issue{
        id: "issue-runtime-droid",
        identifier: "MT-DROID",
        title: "Runtime Droid",
        description: "Use Droid adapter",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert :ok =
               AgentRunner.run(
                 issue,
                 self(),
                 issue_state_fetcher: fn [_issue_id] -> {:ok, [%{issue | state: "Done"}]} end
               )

      assert_receive {:codex_worker_update, "issue-runtime-droid",
                      %{
                        event: :session_started,
                        runtime_adapter: "droid",
                        session_id: session_id,
                        model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                        droid_argv: argv
                      }},
                     500

      assert String.starts_with?(session_id, "droid-MT-DROID-")

      assert ["exec", "--cwd", _workspace, "--output-format", "json", "--auto", "medium", "--model", model | _] =
               argv

      assert model == "custom:CLIProxyAPI-Codex-GPT-5.5-0"

      assert_receive {:codex_worker_update, "issue-runtime-droid",
                      %{
                        event: :turn_completed,
                        runtime_adapter: "droid",
                        session_id: "droid-json-session",
                        model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
                        exit_code: 0,
                        log_path: log_path,
                        execution_identity: %{issue_identifier: "MT-DROID"}
                      }},
                     1_000

      assert File.exists?(log_path)
      refute File.exists?(trace_file)

      trace = File.read!(droid_trace_file)
      assert trace =~ "ARGV:exec --cwd "
      assert trace =~ "--output-format json"
      assert trace =~ "--auto medium"
      assert trace =~ "--model custom:CLIProxyAPI-Codex-GPT-5.5-0"
      assert trace =~ "CWD:"
      assert trace =~ "GP_INSTANCE:"
      assert trace =~ "SYMPHONY_ISSUE_IDENTIFIER:MT-DROID"
    after
      File.rm_rf(test_root)
    end
  end

  test "droid runtime fails closed for non CLIProxyAPI model config" do
    write_workflow_file!(Workflow.workflow_file_path(),
      runtime_adapter: "droid",
      droid_model: "claude-opus-4-8"
    )

    assert {:error, {:invalid_workflow_config, message}} = Config.validate!()
    assert message =~ "droid.model"
    assert message =~ "custom:CLIProxyAPI-"
  end

  test "droid runtime captures invalid JSON and nonzero failures" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-failures-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-FAIL")
      droid_binary = Path.join(test_root, "droid")

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      issue = %Issue{
        id: "issue-runtime-droid-fail",
        identifier: "MT-DROID-FAIL",
        title: "Runtime Droid failures",
        state: "In Progress",
        assigned_to_worker: true
      }

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid"
      )

      File.write!(droid_binary, """
      #!/bin/sh
      printf 'not json at all\\n'
      exit 0
      """)

      File.chmod!(droid_binary, 0o755)

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:error, {:droid_invalid_json, _}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update, %{event: :malformed, raw: raw, exit_code: 0}}, 1_000
      assert raw =~ "not json at all"

      File.write!(droid_binary, """
      #!/bin/sh
      printf 'model auth failed for custom:CLIProxyAPI-Codex-GPT-5.5-0\\n' >&2
      exit 42
      """)

      File.chmod!(droid_binary, 0o755)

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:error, {:droid_exit_status, 42}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update, %{event: :turn_failed, exit_code: 42, raw: raw}}, 1_000
      assert raw =~ "custom:CLIProxyAPI-Codex-GPT-5.5-0"
    after
      File.rm_rf(test_root)
    end
  end

  test "droid runtime times out and records timeout metadata" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-timeout-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-TIMEOUT")
      droid_binary = Path.join(test_root, "droid")

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/bin/sh
      sleep 1
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_turn_timeout_ms: 25,
        droid_stall_timeout_ms: 25
      )

      issue = %Issue{
        id: "issue-runtime-droid-timeout",
        identifier: "MT-DROID-TIMEOUT",
        title: "Runtime Droid timeout",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert Config.runtime_stall_timeout_ms() == 25
      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:error, {:droid_timeout, 25}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update, %{event: :turn_timed_out, duration_ms: duration_ms, log_path: log_path}}, 1_000
      assert duration_ms >= 25
      assert String.ends_with?(log_path, ".log")
    after
      File.rm_rf(test_root)
    end
  end

  test "droid runtime uses configured SSH worker target and preserves gp-agent identity evidence" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-ssh-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    previous_ssh_config = System.get_env("SYMPHONY_SSH_CONFIG")

    on_exit(fn ->
      restore_env("PATH", previous_path)
      restore_env("SYMPHONY_SSH_CONFIG", previous_ssh_config)
    end)

    try do
      trace_file = Path.join(test_root, "ssh.trace")
      fake_ssh = Path.join(test_root, "ssh")
      workspace_root = "/Users/gp-agent/Code/glasspass-workspaces"
      workspace = Path.join(workspace_root, "DEV-241")

      File.mkdir_p!(test_root)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.delete_env("SYMPHONY_SSH_CONFIG")

      File.write!(fake_ssh, """
      #!/bin/sh
      printf 'ARGV:%s\\n' "$*" >> "#{trace_file}"
      printf '%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' '__SYMPHONY_DROID_IDENTITY__' 'gp-agent' '/Users/gp-agent' '#{workspace}' '/Users/gp-agent/.local/bin:/usr/bin' '11' 'DEV-241' 'droid-DEV-241-test' '/Users/gp-agent/.local/bin/droid' 'gp-agent'
      printf '%s\\t%s\\n' '__SYMPHONY_DROID_BRANCH__' 'gp-agent/DEV-241'
      printf '%s\\n' '{"session_id":"droid-DEV-241-test","model_id":"custom:CLIProxyAPI-Codex-GPT-5.5-0","summary":"remote ok"}'
      printf '%s\\t%s\\n' '__SYMPHONY_DROID_EXIT__' '0'
      exit 0
      """)

      File.chmod!(fake_ssh, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        worker_ssh_hosts: ["gp-agent@localhost"],
        droid_command: "droid"
      )

      issue = %Issue{
        id: "issue-dev-241",
        identifier: "DEV-241",
        title: "Droid SSH",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace, worker_host: "gp-agent@localhost")

      assert {:ok, result} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.execution_identity.whoami == "gp-agent"
      assert result.execution_identity.home == "/Users/gp-agent"
      assert result.execution_identity.gp_instance == "11"
      assert result.branch == "gp-agent/DEV-241"

      assert_receive {:droid_update,
                      %{
                        event: :turn_completed,
                        worker_host: "gp-agent@localhost",
                        execution_identity: %{
                          whoami: "gp-agent",
                          home: "/Users/gp-agent",
                          process_owner: "gp-agent"
                        },
                        branch: "gp-agent/DEV-241"
                      }},
                     1_000

      trace = File.read!(trace_file)
      assert trace =~ "gp-agent@localhost bash -lc"
      assert trace =~ workspace
      assert trace =~ "droid"
      assert trace =~ "--cwd"
      assert trace =~ "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      assert trace =~ ". ./.symphony-worker-env"
      assert trace =~ "SYMPHONY_RUN_ID"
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
        phase: "implementation",
        worker_host: "worker-01",
        workspace_path: "/tmp/#{identifier}",
        session_id: "#{adapter}-session",
        model_id: if(adapter == "droid", do: "custom:CLIProxyAPI-Codex-GPT-5.5-0", else: nil),
        log_path: "/tmp/#{identifier}/.symphony/#{adapter}.log",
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
      assert Map.has_key?(entry, :run_id)
      assert Map.has_key?(entry, :phase)
      assert Map.has_key?(entry, :status)
      assert Map.has_key?(entry, :model_id)
      assert Map.has_key?(entry, :log_reference)
      assert Map.has_key?(entry, :failure_reason)
      assert Map.has_key?(entry, :timeout_reason)
      assert Map.has_key?(entry, :turn_count)
      assert Map.has_key?(entry, :started_at)
      assert Map.has_key?(entry, :last_event_at)
      assert Map.has_key?(entry, :last_event)
      assert entry.status == "running"
      assert entry.phase == "implementation"
      assert entry.run_id == entry.session_id
      assert entry.log_reference.path == "/tmp/#{entry.issue_identifier}/.symphony/#{entry.runtime_adapter}.log"
    end
  end

  defp write_raw_workflow!(contents) when is_binary(contents) do
    File.write!(Workflow.workflow_file_path(), contents)

    if Process.whereis(SymphonyElixir.WorkflowStore) do
      SymphonyElixir.WorkflowStore.force_reload()
    end
  end
end

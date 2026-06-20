defmodule SymphonyElixir.RuntimeTest do
  use SymphonyElixir.TestSupport

  alias SymphonyElixir.Runtime
  alias SymphonyElixirWeb.Presenter

  defmodule StaticSnapshotOrchestrator do
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))
    def init(opts), do: {:ok, opts}

    def handle_call(:snapshot, _from, state) do
      {:reply, Keyword.fetch!(state, :snapshot), state}
    end

    def handle_call(:request_refresh, _from, state) do
      {:reply, :unavailable, state}
    end
  end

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
      #!/usr/bin/env bash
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

  test "droid planning no-question path uses stream jsonrpc and initializes spec mode with configured model" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-planning-jsonrpc-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    previous_ssh_config = System.get_env("SYMPHONY_SSH_CONFIG")

    on_exit(fn ->
      restore_env("PATH", previous_path)
      restore_env("SYMPHONY_SSH_CONFIG", previous_ssh_config)
    end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-PLAN")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-planning.trace")
      fake_ssh = Path.join(test_root, "ssh")
      ssh_trace_file = Path.join(test_root, "ssh.trace")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.delete_env("SYMPHONY_SSH_CONFIG")

      File.write!(fake_ssh, """
      #!/usr/bin/env bash
      printf 'SSH_ARGV:%s\\n' "$*" >> "#{ssh_trace_file}"
      last_arg=""
      for arg do
        last_arg="$arg"
      done

      case "$last_arg" in
        *phase-result.json*)
          printf 'PHASE_RESULT_WRITE:%s\\n' "$last_arg" >> "#{ssh_trace_file}"
          ;;
      esac

      exec /bin/bash -lc "$last_arg"
      """)

      File.chmod!(fake_ssh, 0o755)

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"
      printf 'CWD:%s\\n' "$PWD" >> "#{droid_trace_file}"
      saw_routine_permission=0
      saw_exitspecmode_permission=0

      reject_bare_frame() {
        line="$1"

        case "$line" in
          *'"type":"request"'*|*'"type":"response"'*) ;;
          *)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"envelope-guard","error":{"code":-32600,"message":"missing Factory stream envelope type"}}'
            exit 17
            ;;
        esac

        case "$line" in
          *'"factoryApiVersion":"1.0.0"'*) ;;
          *)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"envelope-guard","error":{"code":-32600,"message":"missing Factory API version"}}'
            exit 17
            ;;
        esac

        case "$line" in
          *'"factoryProtocolVersion":"1.86.0"'*) ;;
          *)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"envelope-guard","error":{"code":-32600,"message":"missing Factory protocol version"}}'
            exit 17
            ;;
        esac
      }

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"
        reject_bare_frame "$line"

        case "$line" in
          *droid.initialize_session*)
            if IFS= read -r -t 1 early_line; then
              printf 'STDIN:%s\\n' "$early_line" >> "#{droid_trace_file}"
              reject_bare_frame "$early_line"

              case "$early_line" in
                *droid.add_user_message*)
                  printf 'ORDER:add_user_message_before_init_response\\n' >> "#{droid_trace_file}"
                  printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","error":{"code":-32603,"message":"No active session. Call initialize_session or load_session first."}}'
                  exit 19
                  ;;
              esac
            fi

            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-plan-session","session":{"messages":[]},"settings":{}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-plan-session","notification":{"type":"assistant_text_delta","messageId":"msg-1","blockIndex":0,"textDelta":"Planning summary"}}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-routine","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-routine","name":"exec","input":{"command":"git log --oneline -5"}},"confirmationType":"exec","details":{"type":"exec","fullCommand":"git log --oneline -5","command":"git log --oneline -5","impactLevel":"low"}}],"options":[{"id":"proceed_once","label":"Allow once"},{"id":"cancel","label":"Cancel"}]}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-exitspecmode","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-exitspecmode","name":"ExitSpecMode","input":{"title":"GlassPass planning spec","plan":"## Understanding\\nCapture the approved plan before leaving spec mode.\\n\\n## Validation Plan\\nRun the scoped runtime test."}}}],"options":[{"id":"proceed_once","label":"Approve plan"},{"id":"cancel","label":"Request changes"}]}}'
            ;;
          *permission-routine*)
            saw_routine_permission=1
            ;;
          *permission-exitspecmode*)
            saw_exitspecmode_permission=1
            printf 'POST_EXITSPECMODE_APPLYPATCH_ATTEMPT\n' >> "#{droid_trace_file}"
            printf '%s\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-post-exitspecmode-applypatch","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-applypatch","name":"ApplyPatch","input":{"patch":"*** Begin Patch\n*** Add File: .symphony/phase-result.json\n+{}\n*** End Patch\n"}},"confirmationType":"apply_patch","details":{"type":"apply_patch","impactLevel":"high"}}],"options":[{"id":"proceed_once","label":"Allow once"},{"id":"cancel","label":"Cancel"}]}}'
            printf '%s\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-plan-session","notification":{"type":"droid_working_state_changed","newState":"idle"}}}'
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac

      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        codex_approval_policy: "never",
        worker_ssh_hosts: ["gp-agent@localhost"],
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 2_000,
        droid_read_timeout_ms: 50,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-planning",
        identifier: "MT-DROID-PLAN",
        title: "Runtime Droid planning",
        description: "Use Droid planning adapter",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace, worker_host: "gp-agent@localhost")

      prompt = "plan with default workflow config"

      assert {:ok, result} =
               Runtime.run_turn(session, prompt, issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update,
                      %{
                        event: :session_started,
                        runtime_adapter: "droid",
                        model_id: ^default_model,
                        droid_argv: argv
                      }},
                     1_000

      argv_pairs = Enum.chunk_every(argv, 2, 1, :discard)

      assert ["--input-format", "stream-jsonrpc"] in argv_pairs
      assert ["--output-format", "stream-jsonrpc"] in argv_pairs
      refute ["--output-format", "json"] in argv_pairs
      refute "--model" in argv
      refute prompt in argv

      assert result.session_id == "droid-plan-session"
      assert result.model_id == spec_model
      assert result.status == "completed"
      assert result.summary =~ "Planning summary"

      assert result.result == %{
               "plan" => "## Understanding\nCapture the approved plan before leaving spec mode.\n\n## Validation Plan\nRun the scoped runtime test.",
               "summary" => "GlassPass planning spec",
               "title" => "GlassPass planning spec"
             }

      trace = File.read!(droid_trace_file)
      assert trace =~ "ARGV:exec --cwd "
      assert trace =~ "--input-format stream-jsonrpc"
      assert trace =~ "--output-format stream-jsonrpc"
      assert trace =~ "POST_EXITSPECMODE_APPLYPATCH_ATTEMPT"

      ssh_trace = File.read!(ssh_trace_file)
      assert ssh_trace =~ "gp-agent@localhost bash -lc"
      assert ssh_trace =~ "PHASE_RESULT_WRITE:"

      frames =
        trace
        |> String.split("\n", trim: true)
        |> Enum.filter(&String.starts_with?(&1, "STDIN:"))
        |> Enum.map(fn line ->
          line
          |> String.trim_leading("STDIN:")
          |> Jason.decode!()
        end)

      init_frame = Enum.find(frames, &(&1["method"] == "droid.initialize_session"))
      add_user_frame = Enum.find(frames, &(&1["method"] == "droid.add_user_message"))
      routine_permission_frame = Enum.find(frames, &(&1["id"] == "permission-routine"))
      exitspecmode_permission_frame = Enum.find(frames, &(&1["id"] == "permission-exitspecmode"))
      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))

      Enum.each([init_frame, add_user_frame, close_frame], fn frame ->
        assert %{
                 "jsonrpc" => "2.0",
                 "type" => "request",
                 "factoryApiVersion" => "1.0.0",
                 "factoryProtocolVersion" => "1.86.0"
               } = frame
      end)

      Enum.each([routine_permission_frame, exitspecmode_permission_frame], fn frame ->
        assert %{
                 "jsonrpc" => "2.0",
                 "type" => "response",
                 "factoryApiVersion" => "1.0.0",
                 "factoryProtocolVersion" => "1.86.0"
               } = frame
      end)

      assert %{
               "params" => %{
                 "interactionMode" => "spec",
                 "autonomyLevel" => "high",
                 "specModeModelId" => ^spec_model,
                 "specModeReasoningEffort" => "high",
                 "cwd" => _cwd,
                 "machineId" => machine_id
               }
             } = init_frame

      assert is_binary(machine_id) and machine_id != ""
      assert get_in(add_user_frame, ["params", "text"]) == prompt

      assert get_in(routine_permission_frame, ["result", "selectedOption"]) == "proceed_once"
      assert get_in(routine_permission_frame, ["result", "comment"]) =~ "autonomyLevel=high"

      assert get_in(exitspecmode_permission_frame, ["result", "selectedOption"]) == "proceed_once"
      assert get_in(exitspecmode_permission_frame, ["result", "comment"]) =~ "ExitSpecMode"

      assert get_in(close_frame, ["params", "reason"]) == "other"

      refute trace =~ "ORDER:add_user_message_before_init_response"

      init_index = Enum.find_index(frames, &(&1["method"] == "droid.initialize_session"))
      add_user_index = Enum.find_index(frames, &(&1["method"] == "droid.add_user_message"))
      assert add_user_index > init_index

      exitspecmode_index = Enum.find_index(frames, &(&1["id"] == "permission-exitspecmode"))
      close_index = Enum.find_index(frames, &(&1["method"] == "droid.close_session"))
      assert close_index > exitspecmode_index
      refute Enum.any?(frames, &(&1["id"] == "permission-post-exitspecmode-applypatch"))

      assert_received {:droid_update,
                       %{
                         event: :permission_auto_proceeded,
                         decision: "proceed_once",
                         reason: :low_or_medium_impact
                       }}

      assert_received {:droid_update,
                       %{
                         event: :permission_auto_proceeded,
                         decision: "proceed_once",
                         reason: :exit_spec_mode_approved
                       }}

      assert_received {:droid_update,
                       %{
                         event: :turn_completed,
                         structured_output: %{
                           "plan" => "## Understanding\nCapture the approved plan before leaving spec mode.\n\n## Validation Plan\nRun the scoped runtime test.",
                           "summary" => "GlassPass planning spec",
                           "title" => "GlassPass planning spec"
                         }
                       }}

      assert File.exists?(phase_result_path)

      assert %{
               "phase" => "planning",
               "outcome" => "complete",
               "summary" => "GlassPass planning spec",
               "title" => "GlassPass planning spec",
               "plan" => "## Understanding\nCapture the approved plan before leaving spec mode.\n\n## Validation Plan\nRun the scoped runtime test.",
               "workpad" => "## Understanding\nCapture the approved plan before leaving spec mode.\n\n## Validation Plan\nRun the scoped runtime test."
             } = phase_result_path |> File.read!() |> Jason.decode!()

      refute_received {:droid_update,
                       %{
                         event: :turn_failed,
                         reason: {:droid_jsonrpc_idle_without_completion, _reason}
                       }}
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning ask_user parks with session id and close_session without canned answer" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-planning-ask-user-park-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-ASK-PARK")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-planning-ask-park.trace")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      reject_bare_frame() {
        line="$1"
        case "$line" in
          *'"type":"request"'*|*'"type":"response"'*) ;;
          *) printf 'BARE_FRAME:%s\\n' "$line" >> "#{droid_trace_file}"; exit 17 ;;
        esac
        case "$line" in
          *'"factoryApiVersion":"1.0.0"'*) ;;
          *) printf 'MISSING_FACTORY_API:%s\\n' "$line" >> "#{droid_trace_file}"; exit 17 ;;
        esac
        case "$line" in
          *'"factoryProtocolVersion":"1.86.0"'*) ;;
          *) printf 'MISSING_FACTORY_PROTOCOL:%s\\n' "$line" >> "#{droid_trace_file}"; exit 17 ;;
        esac
      }

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"
        reject_bare_frame "$line"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-ask-park-session","session":{"messages":[]},"settings":{"interactionMode":"spec"}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.ask_user","id":"ask-park","params":{"toolCallId":"ask-tool-park","questions":[{"index":1,"topic":"Database","question":"Which database should the plan target?","options":["Postgres","MySQL"]}]}}'
            ;;
          *ask-park*)
            printf 'ASK_RESPONSE_SHOULD_NOT_BE_SENT:%s\\n' "$line" >> "#{droid_trace_file}"
            exit 21
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-planning-ask-park",
        identifier: "MT-DROID-ASK-PARK",
        title: "Runtime Droid planning ask_user park",
        description: "Use Droid planning adapter",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "plan until a real question", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.status == "needs_input"
      assert result.planning_spec_complete == true
      assert result.planning_spec_parked == true
      assert result.session_id == "droid-ask-park-session"

      trace = File.read!(droid_trace_file)
      refute trace =~ "ASK_RESPONSE_SHOULD_NOT_BE_SENT"
      refute trace =~ "non-interactive"

      frames = jsonrpc_stdin_frames(trace)
      init_frame = Enum.find(frames, &(&1["method"] == "droid.initialize_session"))
      add_user_frame = Enum.find(frames, &(&1["method"] == "droid.add_user_message"))
      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))

      Enum.each([init_frame, add_user_frame, close_frame], fn frame ->
        assert %{
                 "jsonrpc" => "2.0",
                 "type" => "request",
                 "factoryApiVersion" => "1.0.0",
                 "factoryProtocolVersion" => "1.86.0"
               } = frame
      end)

      refute Enum.any?(frames, &(&1["id"] == "ask-park"))
      assert get_in(close_frame, ["params", "reason"]) == "other"

      assert %{
               "phase" => "planning",
               "outcome" => "needs_input",
               "kind" => "ask_user",
               "contract" => "symphony_droid_parked_result_v1",
               "question" => "Which database should the plan target?",
               "options" => ["Postgres", "MySQL"],
               "session_id" => "droid-ask-park-session",
               "droid_session_id" => "droid-ask-park-session"
             } = phase_result_path |> File.read!() |> Jason.decode!()

      assert_received {:droid_update,
                       %{
                         event: :tool_input_parked,
                         kind: "ask_user",
                         session_id: "droid-ask-park-session"
                       }}
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning ExitSpecMode parks plan approval in human mode without answering" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-plan-approval-park-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-PLAN-PARK")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-plan-approval-park.trace")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-plan-approval-session","session":{"messages":[]},"settings":{"interactionMode":"spec"}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-plan-approval","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-plan-approval","name":"ExitSpecMode","input":{"title":"Reviewable planning spec","plan":"## Understanding\\nPark this plan for human approval.\\n\\n## Validation Plan\\nRun the M2 runtime tests."}}}],"options":[{"id":"proceed_once","label":"Approve plan"},{"id":"cancel","label":"Request changes"}]}}'
            ;;
          *permission-plan-approval*)
            printf 'PLAN_APPROVAL_RESPONSE_SHOULD_NOT_BE_SENT:%s\\n' "$line" >> "#{droid_trace_file}"
            exit 25
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_plan_approval: "human",
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-plan-approval-park",
        identifier: "MT-DROID-PLAN-PARK",
        title: "Runtime Droid plan approval park",
        description: "Use Droid planning adapter",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "produce a human-reviewable plan", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.status == "needs_input"
      assert result.planning_spec_parked == true
      assert result.session_id == "droid-plan-approval-session"

      trace = File.read!(droid_trace_file)
      refute trace =~ "PLAN_APPROVAL_RESPONSE_SHOULD_NOT_BE_SENT"

      frames = jsonrpc_stdin_frames(trace)
      refute Enum.any?(frames, &(&1["id"] == "permission-plan-approval"))
      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))
      assert %{"type" => "request", "factoryApiVersion" => "1.0.0"} = close_frame

      assert %{
               "phase" => "planning",
               "outcome" => "needs_input",
               "kind" => "plan_approval",
               "contract" => "symphony_droid_parked_result_v1",
               "summary" => "Reviewable planning spec",
               "title" => "Reviewable planning spec",
               "plan" => "## Understanding\nPark this plan for human approval.\n\n## Validation Plan\nRun the M2 runtime tests.",
               "workpad" => "## Understanding\nPark this plan for human approval.\n\n## Validation Plan\nRun the M2 runtime tests.",
               "question" => question,
               "options" => ["Accept", "Request changes"],
               "session_id" => "droid-plan-approval-session",
               "droid_session_id" => "droid-plan-approval-session"
             } = phase_result_path |> File.read!() |> Jason.decode!()

      assert question =~ "Reviewable planning spec"

      assert_received {:droid_update,
                       %{
                         event: :permission_parked_for_human,
                         kind: "plan_approval",
                         session_id: "droid-plan-approval-session"
                       }}
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning resume loads parked session before adding human answer" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-planning-resume-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-RESUME")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-planning-resume.trace")
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf 'UNEXPECTED_INITIALIZE_SESSION\\n' >> "#{droid_trace_file}"
            exit 22
            ;;
          *droid.load_session*)
            if IFS= read -r -t 1 early_line; then
              printf 'STDIN:%s\\n' "$early_line" >> "#{droid_trace_file}"
              case "$early_line" in
                *droid.add_user_message*)
                  printf 'ORDER:add_user_message_before_load_response\\n' >> "#{droid_trace_file}"
                  printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","error":{"code":-32603,"message":"No active session. Call initialize_session or load_session first."}}'
                  exit 23
                  ;;
              esac
            fi

            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-load-session","result":{"sessionId":"droid-ask-park-session","session":{"messages":[]},"settings":{"interactionMode":"spec","specModeModelId":"custom:CLIProxyAPI-Claude-Opus-4.8-0","specModeReasoningEffort":"high"}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-ask-park-session","notification":{"type":"assistant_text_delta","messageId":"msg-1","blockIndex":0,"textDelta":"Resumed plan complete"}}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-ask-park-session","notification":{"type":"agent_turn_completed","tokenUsage":{"inputTokens":1,"outputTokens":1}}}}'
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      resume_marker = """
      <!-- symphony:droid-parked-resume
      {"kind":"ask_user","session_id":"droid-ask-park-session","questions":[{"question_index":0,"question":"Which database should own the typical "audit" trail?","options":["Mongo","Postgres"]},{"question_index":1,"question":"Which cache should be used?","options":["Redis","Memory"]}],"answers":[{"question_index":0,"answer":"Postgres"},{"question_index":1,"answer":"Redis"}],"answer":"Use Postgres for the plan."}
      -->
      """

      issue = %Issue{
        id: "issue-runtime-droid-planning-resume",
        identifier: "MT-DROID-RESUME",
        title: "Runtime Droid planning resume",
        description: "Human answered the parked question.\n\n#{resume_marker}",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "this prompt should not be sent on resume", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.status == "completed"
      assert result.session_id == "droid-ask-park-session"
      assert result.summary == "Resumed plan complete"

      trace = File.read!(droid_trace_file)
      refute trace =~ "UNEXPECTED_INITIALIZE_SESSION"
      refute trace =~ "ORDER:add_user_message_before_load_response"

      frames = jsonrpc_stdin_frames(trace)
      load_frame = Enum.find(frames, &(&1["method"] == "droid.load_session"))
      add_user_frame = Enum.find(frames, &(&1["method"] == "droid.add_user_message"))
      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))

      Enum.each([load_frame, add_user_frame, close_frame], fn frame ->
        assert %{
                 "jsonrpc" => "2.0",
                 "type" => "request",
                 "factoryApiVersion" => "1.0.0",
                 "factoryProtocolVersion" => "1.86.0"
               } = frame
      end)

      assert get_in(load_frame, ["params", "sessionId"]) == "droid-ask-park-session"
      assert get_in(load_frame, ["params", "loadAllMessages"]) == false
      assert get_in(add_user_frame, ["params", "text"]) == "Use Postgres for the plan."
      assert get_in(add_user_frame, ["params", "userMessageSource"]) == "cli_exec"
      assert get_in(close_frame, ["params", "reason"]) == "other"

      refute Enum.any?(frames, &(&1["method"] == "droid.initialize_session"))

      load_index = Enum.find_index(frames, &(&1["method"] == "droid.load_session"))
      add_user_index = Enum.find_index(frames, &(&1["method"] == "droid.add_user_message"))
      close_index = Enum.find_index(frames, &(&1["method"] == "droid.close_session"))
      assert load_index < add_user_index
      assert add_user_index < close_index
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning plan approval accept resumes same session and approves fresh ExitSpecMode" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-plan-approval-accept-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-PLAN-ACCEPT")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-plan-approval-accept.trace")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf 'UNEXPECTED_INITIALIZE_SESSION\\n' >> "#{droid_trace_file}"
            exit 26
            ;;
          *droid.load_session*)
            if IFS= read -r -t 1 early_line; then
              printf 'STDIN:%s\\n' "$early_line" >> "#{droid_trace_file}"
              case "$early_line" in
                *droid.add_user_message*)
                  printf 'ORDER:add_user_message_before_load_response\\n' >> "#{droid_trace_file}"
                  exit 27
                  ;;
              esac
            fi
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-load-session","result":{"sessionId":"droid-plan-approval-session","session":{"messages":[]},"settings":{"interactionMode":"spec"}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-plan-approval-fresh","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-plan-fresh","name":"ExitSpecMode","input":{"title":"Accepted planning spec","plan":"## Understanding\\nThe human accepted the previously parked plan."}}}],"options":[{"id":"proceed_once","label":"Approve plan"},{"id":"cancel","label":"Request changes"}]}}'
            ;;
          *permission-plan-approval-fresh*)
            printf 'FRESH_EXITSPECMODE_RESPONSE:%s\\n' "$line" >> "#{droid_trace_file}"
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_plan_approval: "human",
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      resume_marker = """
      <!-- symphony:droid-parked-resume
      {"kind":"plan_approval","session_id":"droid-plan-approval-session","decision":"accept","answer":"the previously proposed plan is approved as-is; call ExitSpecMode now"}
      -->
      """

      issue = %Issue{
        id: "issue-runtime-droid-plan-approval-accept",
        identifier: "MT-DROID-PLAN-ACCEPT",
        title: "Runtime Droid plan approval accept",
        description: "Human accepted the parked plan.\n\n#{resume_marker}",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "this prompt should not be sent on plan accept", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.status == "completed"
      assert result.planning_spec_complete == true
      assert result.session_id == "droid-plan-approval-session"

      trace = File.read!(droid_trace_file)
      refute trace =~ "UNEXPECTED_INITIALIZE_SESSION"
      refute trace =~ "ORDER:add_user_message_before_load_response"

      frames = jsonrpc_stdin_frames(trace)
      load_frame = Enum.find(frames, &(&1["method"] == "droid.load_session"))
      add_user_frame = Enum.find(frames, &(&1["method"] == "droid.add_user_message"))
      permission_frame = Enum.find(frames, &(&1["id"] == "permission-plan-approval-fresh"))
      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))

      Enum.each([load_frame, add_user_frame, permission_frame, close_frame], fn frame ->
        assert %{
                 "jsonrpc" => "2.0",
                 "factoryApiVersion" => "1.0.0",
                 "factoryProtocolVersion" => "1.86.0"
               } = frame
      end)

      assert get_in(load_frame, ["params", "sessionId"]) == "droid-plan-approval-session"
      assert get_in(add_user_frame, ["params", "text"]) == "the previously proposed plan is approved as-is; call ExitSpecMode now"
      assert get_in(permission_frame, ["result", "selectedOption"]) == "proceed_once"

      load_index = Enum.find_index(frames, &(&1["method"] == "droid.load_session"))
      add_user_index = Enum.find_index(frames, &(&1["method"] == "droid.add_user_message"))
      permission_index = Enum.find_index(frames, &(&1["id"] == "permission-plan-approval-fresh"))
      close_index = Enum.find_index(frames, &(&1["method"] == "droid.close_session"))
      assert load_index < add_user_index
      assert add_user_index < permission_index
      assert permission_index < close_index

      assert %{
               "phase" => "planning",
               "outcome" => "complete",
               "summary" => "Accepted planning spec",
               "plan" => "## Understanding\nThe human accepted the previously parked plan.",
               "workpad" => "## Understanding\nThe human accepted the previously parked plan."
             } = phase_result_path |> File.read!() |> Jason.decode!()
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning plan approval changes resume refines and re-parks the new plan" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-plan-approval-changes-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-PLAN-CHANGES")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-plan-approval-changes.trace")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.load_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-load-session","result":{"sessionId":"droid-plan-approval-session","session":{"messages":[]},"settings":{"interactionMode":"spec"}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-refined-plan","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-refined","name":"ExitSpecMode","input":{"title":"Refined planning spec","plan":"## Understanding\\nThe plan now uses Postgres instead of MySQL."}}}],"options":[{"id":"proceed_once","label":"Approve plan"},{"id":"cancel","label":"Request changes"}]}}'
            ;;
          *permission-refined-plan*)
            printf 'REFINED_PLAN_RESPONSE_SHOULD_NOT_BE_SENT:%s\\n' "$line" >> "#{droid_trace_file}"
            exit 28
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_plan_approval: "human",
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      resume_marker = """
      <!-- symphony:droid-parked-resume
      {"kind":"plan_approval","session_id":"droid-plan-approval-session","decision":"changes","answer":"Please use Postgres instead of MySQL."}
      -->
      """

      issue = %Issue{
        id: "issue-runtime-droid-plan-approval-changes",
        identifier: "MT-DROID-PLAN-CHANGES",
        title: "Runtime Droid plan approval changes",
        description: "Human requested changes on the parked plan.\n\n#{resume_marker}",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "this prompt should not be sent on plan changes", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.status == "needs_input"
      assert result.planning_spec_parked == true
      assert result.session_id == "droid-plan-approval-session"

      trace = File.read!(droid_trace_file)
      refute trace =~ "REFINED_PLAN_RESPONSE_SHOULD_NOT_BE_SENT"

      frames = jsonrpc_stdin_frames(trace)
      load_frame = Enum.find(frames, &(&1["method"] == "droid.load_session"))
      add_user_frame = Enum.find(frames, &(&1["method"] == "droid.add_user_message"))
      refute Enum.any?(frames, &(&1["id"] == "permission-refined-plan"))

      assert get_in(load_frame, ["params", "sessionId"]) == "droid-plan-approval-session"
      assert get_in(add_user_frame, ["params", "text"]) == "Please use Postgres instead of MySQL."

      assert %{
               "phase" => "planning",
               "outcome" => "needs_input",
               "kind" => "plan_approval",
               "summary" => "Refined planning spec",
               "title" => "Refined planning spec",
               "plan" => "## Understanding\nThe plan now uses Postgres instead of MySQL.",
               "options" => ["Accept", "Request changes"],
               "session_id" => "droid-plan-approval-session"
             } = phase_result_path |> File.read!() |> Jason.decode!()
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning beyond-high permission parks for human decision instead of auto-denying" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-planning-permission-park-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-PERMISSION-PARK")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-planning-permission-park.trace")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-permission-park-session","session":{"messages":[]},"settings":{"interactionMode":"spec"}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-beyond-park","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-beyond","name":"Execute","input":{"command":"rm -rf build-output"}},"confirmationType":"exec","details":{"type":"exec","fullCommand":"rm -rf build-output","command":"rm -rf build-output","impactLevel":"high"}}],"options":[{"id":"proceed_once","label":"Allow once"},{"id":"cancel","label":"Cancel"}]}}'
            ;;
          *permission-beyond-park*)
            printf 'PERMISSION_RESPONSE_SHOULD_NOT_BE_SENT:%s\\n' "$line" >> "#{droid_trace_file}"
            exit 24
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-planning-permission-park",
        identifier: "MT-DROID-PERMISSION-PARK",
        title: "Runtime Droid planning permission park",
        description: "Use Droid planning adapter",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "plan until a beyond-high action", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.status == "needs_input"
      assert result.planning_spec_parked == true
      assert result.session_id == "droid-permission-park-session"

      trace = File.read!(droid_trace_file)
      refute trace =~ "PERMISSION_RESPONSE_SHOULD_NOT_BE_SENT"

      frames = jsonrpc_stdin_frames(trace)
      refute Enum.any?(frames, &(&1["id"] == "permission-beyond-park"))

      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))

      assert %{
               "type" => "request",
               "factoryApiVersion" => "1.0.0",
               "factoryProtocolVersion" => "1.86.0"
             } = close_frame

      assert %{
               "phase" => "planning",
               "outcome" => "needs_input",
               "kind" => "permission_escalation",
               "contract" => "symphony_droid_parked_result_v1",
               "question" => question,
               "options" => ["Approve once", "Deny"],
               "session_id" => "droid-permission-park-session",
               "droid_session_id" => "droid-permission-park-session",
               "permission" => %{"tool_names" => ["Execute"], "commands" => ["rm -rf build-output"]}
             } = phase_result_path |> File.read!() |> Jason.decode!()

      assert question =~ "Execute"
      assert question =~ "rm -rf build-output"

      assert_received {:droid_update,
                       %{
                         event: :permission_parked_for_human,
                         kind: "permission_escalation",
                         session_id: "droid-permission-park-session"
                       }}
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning terminal ExitSpecMode completes when close_session never exits cleanly" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-planning-terminal-close-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-TERMINAL-CLOSE")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-planning-terminal-close.trace")
      close_seen_file = Path.join(test_root, "close-session-seen")
      phase_result_path = Path.join([workspace, ".symphony", "phase-result.json"])
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"
      trap 'printf "TERM_FROM_STOP_PORT\\n" >> "#{droid_trace_file}"; if [ -f "#{phase_result_path}" ]; then printf "PHASE_RESULT_PRESENT_BEFORE_STOP\\n" >> "#{droid_trace_file}"; else printf "PHASE_RESULT_MISSING_BEFORE_STOP\\n" >> "#{droid_trace_file}"; fi; if [ -f "#{close_seen_file}" ]; then printf "CLOSE_SESSION_PRECEDED_STOP\\n" >> "#{droid_trace_file}"; else printf "CLOSE_SESSION_MISSING_BEFORE_STOP\\n" >> "#{droid_trace_file}"; fi; exit 137' TERM

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-terminal-close-session","session":{"messages":[]},"settings":{}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-exitspecmode","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-exitspecmode","name":"ExitSpecMode","input":{"title":"Terminal close spec","plan":"## Understanding\\nWait for the child to exit cleanly after close_session."}}}],"options":[{"id":"proceed_once","label":"Approve plan"},{"id":"cancel","label":"Request changes"}]}}'
            ;;
          *permission-exitspecmode*)
            printf 'EXITSPECMODE_APPROVED\\n' >> "#{droid_trace_file}"
            ;;
          *droid.close_session*)
            if [ -f "#{phase_result_path}" ]; then
              printf 'PHASE_RESULT_PRESENT_BEFORE_CLOSE\\n' >> "#{droid_trace_file}"
            else
              printf 'PHASE_RESULT_MISSING_BEFORE_CLOSE\\n' >> "#{droid_trace_file}"
            fi
            printf 'CLOSE_SESSION_SEEN\\n' >> "#{droid_trace_file}"
            : > "#{close_seen_file}"
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            while true; do read -r -t 0.1 _unused || true; done
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-planning-terminal-close",
        identifier: "MT-DROID-TERMINAL-CLOSE",
        title: "Runtime Droid planning terminal close",
        description: "Use Droid planning adapter",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:ok, result} =
               Runtime.run_turn(session, "plan and close cleanly", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert result.planning_spec_complete == true
      assert result.status == "completed"

      assert result.result == %{
               "plan" => "## Understanding\nWait for the child to exit cleanly after close_session.",
               "summary" => "Terminal close spec",
               "title" => "Terminal close spec"
             }

      trace = File.read!(droid_trace_file)
      trace_lines = String.split(trace, "\n", trim: true)
      phase_result_before_close_index = Enum.find_index(trace_lines, &(&1 == "PHASE_RESULT_PRESENT_BEFORE_CLOSE"))
      close_index = Enum.find_index(trace_lines, &(&1 == "CLOSE_SESSION_SEEN"))
      stop_index = Enum.find_index(trace_lines, &(&1 == "TERM_FROM_STOP_PORT"))

      assert is_integer(phase_result_before_close_index)
      assert is_integer(close_index)
      assert is_integer(stop_index)
      assert phase_result_before_close_index < close_index
      assert close_index < stop_index
      assert trace =~ "PHASE_RESULT_PRESENT_BEFORE_STOP"
      assert trace =~ "CLOSE_SESSION_PRECEDED_STOP"
      refute trace =~ "PHASE_RESULT_MISSING_BEFORE_CLOSE"
      refute trace =~ "PHASE_RESULT_MISSING_BEFORE_STOP"
      refute trace =~ "CLOSE_SESSION_MISSING_BEFORE_STOP"

      assert %{
               "phase" => "planning",
               "outcome" => "complete",
               "summary" => "Terminal close spec",
               "title" => "Terminal close spec",
               "plan" => "## Understanding\nWait for the child to exit cleanly after close_session.",
               "workpad" => "## Understanding\nWait for the child to exit cleanly after close_session."
             } = phase_result_path |> File.read!() |> Jason.decode!()

      assert_received {:droid_update,
                       %{
                         event: :turn_completed,
                         status: "completed",
                         structured_output: %{
                           "plan" => "## Understanding\nWait for the child to exit cleanly after close_session.",
                           "summary" => "Terminal close spec",
                           "title" => "Terminal close spec"
                         }
                       }}

      refute_received {:droid_update, %{event: :turn_failed, reason: {:droid_exit_status, 137}}}
      refute_received {:droid_update, %{event: :turn_failed, reason: :droid_jsonrpc_terminal_close_timeout}}
      refute_received {:droid_update, %{event: :turn_failed}}
    after
      File.rm_rf(test_root)
    end
  end

  test "droid planning idle guard closes jsonrpc session after denied permission without completion" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-planning-idle-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-IDLE")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-planning-idle.trace")
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{droid_trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-idle-session","session":{"messages":[]},"settings":{}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-exitspecmode-missing-plan","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-exitspecmode","name":"ExitSpecMode","input":{"title":"Missing plan"}}}],"options":[{"id":"proceed_once","label":"Allow once"},{"id":"cancel","label":"Cancel"}]}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-idle-session","notification":{"type":"droid_working_state_changed","newState":"idle"}}}'
            ;;
          *permission-exitspecmode-missing-plan*)
            printf 'DENIED:%s\\n' "$line" >> "#{droid_trace_file}"
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-planning-idle",
        identifier: "MT-DROID-IDLE",
        title: "Runtime Droid planning idle guard",
        description: "Use Droid planning adapter",
        state: "Planning",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      started_ms = System.monotonic_time(:millisecond)

      assert {:error, {:droid_jsonrpc_idle_without_completion, :permission_denied}} =
               Runtime.run_turn(session, "plan without hanging", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      elapsed_ms = System.monotonic_time(:millisecond) - started_ms
      assert elapsed_ms < 2_000

      trace = File.read!(droid_trace_file)

      frames =
        trace
        |> String.split("\n", trim: true)
        |> Enum.filter(&String.starts_with?(&1, "STDIN:"))
        |> Enum.map(fn line ->
          line
          |> String.trim_leading("STDIN:")
          |> Jason.decode!()
        end)

      permission_frame = Enum.find(frames, &(&1["id"] == "permission-exitspecmode-missing-plan"))
      close_frame = Enum.find(frames, &(&1["method"] == "droid.close_session"))

      assert get_in(permission_frame, ["result", "selectedOption"]) == "cancel"
      assert %{"type" => "request", "factoryApiVersion" => "1.0.0"} = close_frame
      assert get_in(close_frame, ["params", "reason"]) == "other"

      assert_received {:droid_update,
                       %{
                         event: :permission_auto_denied,
                         decision: "cancel",
                         reason: :exit_spec_mode_missing_plan_or_proceed_option
                       }}

      assert_received {:droid_update,
                       %{
                         event: :turn_failed,
                         reason: {:droid_jsonrpc_idle_without_completion, :permission_denied}
                       }}
    after
      File.rm_rf(test_root)
    end
  end

  test "droid non-planning mission argv remains buffered json byte identical" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-nonplanning-#{System.unique_integer([:positive])}"
      )

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-MISSION")
      droid_binary = Path.join(test_root, "droid")
      droid_trace_file = Path.join(test_root, "droid-nonplanning.trace")
      cli_proxy_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"

      File.mkdir_p!(workspace)

      File.write!(droid_binary, """
      #!/bin/sh
      printf 'ARGV:%s\\n' "$*" >> "#{droid_trace_file}"
      printf '%s\\n' '{"session_id":"droid-mission-session","model_id":"#{cli_proxy_model}","status":"completed","summary":"Droid mission completed","result":{"ok":true}}'
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: droid_binary,
        droid_mission: true,
        droid_worker_model: cli_proxy_model,
        droid_validator_model: cli_proxy_model,
        droid_spec_model: "custom:CLIProxyAPI-Claude-Opus-4.8-0"
      )

      issue = %Issue{
        id: "issue-runtime-droid-mission",
        identifier: "MT-DROID-MISSION",
        title: "Runtime Droid mission",
        description: "Use Droid mission adapter",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace)

      prompt = "ship with default workflow config"

      assert {:ok, _result} =
               Runtime.run_turn(session, prompt, issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update,
                      %{
                        event: :session_started,
                        runtime_adapter: "droid",
                        session_id: session_id,
                        model_id: ^cli_proxy_model,
                        droid_argv: argv
                      }},
                     1_000

      assert {:ok, canonical_workspace} = SymphonyElixir.PathSafety.canonicalize(workspace)

      expected_argv = [
        "exec",
        "--cwd",
        canonical_workspace,
        "--output-format",
        "json",
        "--auto",
        "medium",
        "--model",
        cli_proxy_model,
        "--mission",
        "--worker-model",
        cli_proxy_model,
        "--validator-model",
        cli_proxy_model,
        "--tag",
        "symphony",
        "--tag",
        "issue:MT-DROID-MISSION",
        "--log-group-id",
        "symphony-#{session_id}",
        "[prompt redacted]"
      ]

      assert argv == expected_argv

      trace = File.read!(droid_trace_file)
      assert trace =~ "ARGV:" <> (expected_argv |> List.replace_at(-1, prompt) |> Enum.join(" "))
      assert trace =~ "--output-format json"
      assert trace =~ "--auto medium"
      assert trace =~ "--model #{cli_proxy_model}"
      assert trace =~ "--mission"
      refute trace =~ "stream-jsonrpc"
      refute trace =~ "--spec-model"
      refute trace =~ "--use-spec"
    after
      File.rm_rf(test_root)
    end
  end

  test "agent runner stops after terminal Planning spec completion without state refresh" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-agent-runner-planning-terminal-stop-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      droid_binary = Path.join(test_root, "droid")
      trace_file = Path.join(test_root, "droid-agent-runner-terminal.trace")
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace_root)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'RUN:%s\\n' "$$" >> "#{trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-agent-runner-terminal-session","session":{"messages":[]},"settings":{}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.request_permission","id":"permission-exitspecmode","params":{"toolUses":[{"toolUse":{"type":"tool_use","id":"tool-exitspecmode","name":"ExitSpecMode","input":{"title":"Terminal runner spec","plan":"## Understanding\\nTerminal Planning completions stop the runner loop."}}}],"options":[{"id":"proceed_once","label":"Approve plan"},{"id":"cancel","label":"Request changes"}]}}'
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        tracker_active_states: ["Planning", "In Progress"],
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100,
        max_turns: 3
      )

      parent = self()

      state_fetcher = fn [_issue_id] ->
        send(parent, :state_fetch_was_consulted_after_terminal_completion)

        {:ok,
         [
           %Issue{
             id: "issue-agent-runner-terminal",
             identifier: "MT-DROID-RUNNER-TERMINAL",
             title: "Terminal runner stop",
             description: "Still active in Linear until after_run runs",
             state: "Planning",
             assigned_to_worker: true
           }
         ]}
      end

      issue = %Issue{
        id: "issue-agent-runner-terminal",
        identifier: "MT-DROID-RUNNER-TERMINAL",
        title: "Terminal runner stop",
        description: "Still active in Linear until after_run runs",
        state: "Planning",
        assigned_to_worker: true
      }

      assert :ok = AgentRunner.run(issue, nil, issue_state_fetcher: state_fetcher)
      refute_receive :state_fetch_was_consulted_after_terminal_completion, 200

      trace = File.read!(trace_file)
      assert length(Regex.scan(~r/^RUN:/m, trace)) == 1
      assert length(Regex.scan(~r/droid\.add_user_message/, trace)) == 1
    after
      File.rm_rf(test_root)
    end
  end

  test "agent runner still continues after non-terminal active Planning turn" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-agent-runner-planning-nonterminal-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      droid_binary = Path.join(test_root, "droid")
      trace_file = Path.join(test_root, "droid-agent-runner-nonterminal.trace")
      default_model = "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      spec_model = "custom:CLIProxyAPI-Claude-Opus-4.8-0"

      File.mkdir_p!(workspace_root)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))

      File.write!(droid_binary, """
      #!/usr/bin/env bash
      printf 'RUN:%s\\n' "$$" >> "#{trace_file}"

      while IFS= read -r line; do
        printf 'STDIN:%s\\n' "$line" >> "#{trace_file}"

        case "$line" in
          *droid.initialize_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-init","result":{"sessionId":"droid-agent-runner-nonterminal-session","session":{"messages":[]},"settings":{}}}'
            ;;
          *droid.add_user_message*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-add-user-message","result":{"queued":true}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-agent-runner-nonterminal-session","notification":{"type":"assistant_text_delta","messageId":"msg-1","blockIndex":0,"textDelta":"Planning turn completed normally"}}}'
            printf '%s\\n' '{"jsonrpc":"2.0","method":"droid.session_notification","params":{"sessionId":"droid-agent-runner-nonterminal-session","notification":{"type":"agent_turn_completed","tokenUsage":{"inputTokens":1,"outputTokens":1}}}}'
            ;;
          *droid.close_session*)
            printf '%s\\n' '{"jsonrpc":"2.0","id":"symphony-droid-close-session","result":{"success":true}}'
            exit 0
            ;;
        esac
      done
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        tracker_active_states: ["Planning", "In Progress"],
        droid_command: "droid",
        droid_model: default_model,
        droid_spec_model: spec_model,
        droid_turn_timeout_ms: 5_000,
        droid_read_timeout_ms: 20,
        droid_stall_timeout_ms: 100,
        max_turns: 3
      )

      parent = self()

      state_fetcher = fn [_issue_id] ->
        attempt = Process.get(:agent_runner_nonterminal_fetch_count, 0) + 1
        Process.put(:agent_runner_nonterminal_fetch_count, attempt)
        send(parent, {:state_fetch_after_nonterminal_turn, attempt})

        state =
          if attempt == 1 do
            "Planning"
          else
            "Done"
          end

        {:ok,
         [
           %Issue{
             id: "issue-agent-runner-nonterminal",
             identifier: "MT-DROID-RUNNER-NONTERMINAL",
             title: "Non-terminal runner continuation",
             description: "Planning remains active after a normal turn",
             state: state,
             assigned_to_worker: true
           }
         ]}
      end

      issue = %Issue{
        id: "issue-agent-runner-nonterminal",
        identifier: "MT-DROID-RUNNER-NONTERMINAL",
        title: "Non-terminal runner continuation",
        description: "Planning remains active after a normal turn",
        state: "Planning",
        assigned_to_worker: true
      }

      assert :ok = AgentRunner.run(issue, nil, issue_state_fetcher: state_fetcher)
      assert_receive {:state_fetch_after_nonterminal_turn, 1}
      assert_receive {:state_fetch_after_nonterminal_turn, 2}

      trace = File.read!(trace_file)
      assert length(Regex.scan(~r/^RUN:/m, trace)) == 2
      assert length(Regex.scan(~r/droid\.add_user_message/, trace)) == 2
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
      System.cmd("git", ["-C", workspace, "init", "-b", "gp-agent/MT-DROID-FAIL"], stderr_to_stdout: true)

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
      canonical_workspace = session.workspace

      assert {:error, {:droid_invalid_json, _}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update,
                      %{
                        event: :malformed,
                        raw: raw,
                        exit_code: 0,
                        droid_command: "droid",
                        droid_argv: invalid_json_argv,
                        execution_identity: %{
                          issue_identifier: "MT-DROID-FAIL",
                          run_id: invalid_json_run_id
                        },
                        branch: "gp-agent/MT-DROID-FAIL",
                        log_path: invalid_json_log_path,
                        duration_ms: invalid_json_duration_ms
                      }},
                     1_000

      assert raw =~ "not json at all"
      assert ["exec", "--cwd", ^canonical_workspace, "--output-format", "json" | _] = invalid_json_argv
      assert String.starts_with?(invalid_json_run_id, "droid-MT-DROID-FAIL-")
      assert String.ends_with?(invalid_json_log_path, ".log")
      assert is_integer(invalid_json_duration_ms)

      File.write!(droid_binary, """
      #!/bin/sh
      printf 'model auth failed for custom:CLIProxyAPI-Codex-GPT-5.5-0\\n' >&2
      exit 42
      """)

      File.chmod!(droid_binary, 0o755)

      assert {:ok, session} = Runtime.start_session(workspace)

      assert {:error, {:droid_exit_status, 42}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update,
                      %{
                        event: :turn_failed,
                        reason: {:droid_exit_status, 42},
                        exit_code: 42,
                        raw: raw,
                        droid_command: "droid",
                        droid_argv: failed_argv,
                        execution_identity: %{
                          issue_identifier: "MT-DROID-FAIL",
                          run_id: failed_run_id
                        },
                        branch: "gp-agent/MT-DROID-FAIL",
                        log_path: failed_log_path,
                        duration_ms: failed_duration_ms
                      }},
                     1_000

      assert raw =~ "custom:CLIProxyAPI-Codex-GPT-5.5-0"
      assert ["exec", "--cwd", ^canonical_workspace, "--output-format", "json" | _] = failed_argv
      assert String.starts_with?(failed_run_id, "droid-MT-DROID-FAIL-")
      assert String.ends_with?(failed_log_path, ".log")
      assert is_integer(failed_duration_ms)
    after
      File.rm_rf(test_root)
    end
  end

  test "droid runtime reports pre-spawn startup diagnostics" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-startup-failure-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-STARTUP")

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root)

      issue = %Issue{
        id: "issue-runtime-droid-startup",
        identifier: "MT-DROID-STARTUP",
        title: "Runtime Droid startup failure",
        state: "In Progress",
        assigned_to_worker: true
      }

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid"
      )

      assert {:ok, session} = Runtime.start_session(workspace)
      canonical_workspace = session.workspace

      assert {:error, :bash_not_found} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      assert_receive {:droid_update,
                      %{
                        event: :startup_failed,
                        reason: :bash_not_found,
                        droid_command: "droid",
                        droid_argv: startup_argv,
                        session_id: startup_session_id,
                        log_path: startup_log_path,
                        workspace_path: ^canonical_workspace,
                        issue_identifier: "MT-DROID-STARTUP",
                        attempt: 1
                      }},
                     1_000

      assert ["exec", "--cwd", ^canonical_workspace, "--output-format", "json" | _] = startup_argv
      assert String.starts_with?(startup_session_id, "droid-MT-DROID-STARTUP-")
      assert String.ends_with?(startup_log_path, ".log")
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
    droid_pid_file = Path.join(test_root, "droid.pid")
    child_pid_file = Path.join(test_root, "child.pid")

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-TIMEOUT")
      droid_binary = Path.join(test_root, "droid")

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.cmd("git", ["-C", workspace, "init", "-b", "gp-agent/MT-DROID-TIMEOUT"], stderr_to_stdout: true)

      File.write!(droid_binary, """
      #!/bin/sh
      printf '%s\\n' "$$" > "#{droid_pid_file}"
      (trap '' HUP TERM; while true; do sleep 1; done) &
      printf '%s\\n' "$!" > "#{child_pid_file}"
      wait
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_turn_timeout_ms: 500,
        droid_stall_timeout_ms: 500
      )

      issue = %Issue{
        id: "issue-runtime-droid-timeout",
        identifier: "MT-DROID-TIMEOUT",
        title: "Runtime Droid timeout",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert Config.runtime_stall_timeout_ms() == 500
      assert {:ok, session} = Runtime.start_session(workspace)
      canonical_workspace = session.workspace

      assert {:error, {:droid_timeout, 500}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      droid_pid = wait_for_pid_file!(droid_pid_file)
      child_pid = wait_for_pid_file!(child_pid_file)

      assert_receive {:droid_update,
                      %{
                        event: :turn_timed_out,
                        reason: {:droid_timeout, 500},
                        timeout_reason: "droid timed out after 500ms",
                        duration_ms: duration_ms,
                        log_path: log_path,
                        droid_command: "droid",
                        droid_argv: timeout_argv,
                        workspace_path: ^canonical_workspace,
                        issue_identifier: "MT-DROID-TIMEOUT",
                        execution_identity: %{
                          issue_identifier: "MT-DROID-TIMEOUT",
                          run_id: timeout_run_id,
                          pwd: ^canonical_workspace
                        },
                        branch: "gp-agent/MT-DROID-TIMEOUT",
                        payload: %{timeout_ms: 500, timeout_reason: "droid timed out after 500ms"}
                      }},
                     1_000

      assert duration_ms >= 500
      assert String.starts_with?(timeout_run_id, "droid-MT-DROID-TIMEOUT-")
      assert String.ends_with?(log_path, ".log")
      assert ["exec", "--cwd", ^canonical_workspace, "--output-format", "json" | _] = timeout_argv
      refute_process_alive_eventually(droid_pid)
      refute_process_alive_eventually(child_pid, 80)
    after
      cleanup_pid_file(child_pid_file)
      cleanup_pid_file(droid_pid_file)
      File.rm_rf(test_root)
    end
  end

  test "droid runtime refreshes activity while silent long-running exec remains alive" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-silent-heartbeat-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-SILENT")
      droid_binary = Path.join(test_root, "droid")

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.cmd("git", ["-C", workspace, "init", "-b", "gp-agent/MT-DROID-SILENT"], stderr_to_stdout: true)

      File.write!(droid_binary, """
      #!/bin/sh
      sleep 0.25
      printf '%s\\n' '{"session_id":"droid-silent-session","model_id":"custom:CLIProxyAPI-Codex-GPT-5.5-0","status":"completed","summary":"silent droid completed","result":{"ok":true}}'
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_turn_timeout_ms: 1_000,
        droid_read_timeout_ms: 50,
        droid_stall_timeout_ms: 100
      )

      issue = %Issue{
        id: "issue-runtime-droid-silent",
        identifier: "MT-DROID-SILENT",
        title: "Runtime Droid silent heartbeat",
        state: "In Progress",
        assigned_to_worker: true
      }

      {:ok, update_agent} = Agent.start_link(fn -> [] end)

      on_exit(fn ->
        if Process.alive?(update_agent), do: Agent.stop(update_agent)
      end)

      assert {:ok, result} =
               Runtime.run_turn(
                 elem(Runtime.start_session(workspace), 1),
                 "prompt",
                 issue,
                 on_message: fn update -> Agent.update(update_agent, &[update | &1]) end
               )

      assert result.status == "completed"
      assert result.session_id == "droid-silent-session"

      updates = Agent.get(update_agent, &Enum.reverse/1)

      assert Enum.any?(updates, fn
               %{
                 event: :notification,
                 payload: %{
                   "method" => "droid/heartbeat",
                   "params" => %{duration_ms: duration_ms, status: "running"}
                 }
               }
               when is_integer(duration_ms) and duration_ms >= 40 ->
                 true

               _ ->
                 false
             end)

      refute Enum.any?(updates, &(&1[:event] == :turn_timed_out))
    after
      File.rm_rf(test_root)
    end
  end

  test "real droid timeout update preserves diagnostics through retry and presenter payloads" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-timeout-retry-#{System.unique_integer([:positive])}"
      )

    previous_path = System.get_env("PATH")
    on_exit(fn -> restore_env("PATH", previous_path) end)
    droid_pid_file = Path.join(test_root, "droid.pid")
    child_pid_file = Path.join(test_root, "child.pid")

    try do
      workspace_root = Path.join(test_root, "workspaces")
      workspace = Path.join(workspace_root, "MT-DROID-RETRY")
      droid_binary = Path.join(test_root, "droid")

      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.cmd("git", ["-C", workspace, "init", "-b", "gp-agent/MT-DROID-RETRY"], stderr_to_stdout: true)

      File.write!(droid_binary, """
      #!/bin/sh
      printf '%s\\n' "$$" > "#{droid_pid_file}"
      (trap '' HUP TERM; while true; do sleep 1; done) &
      printf '%s\\n' "$!" > "#{child_pid_file}"
      wait
      """)

      File.chmod!(droid_binary, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        tracker_kind: "memory",
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        droid_command: "droid",
        droid_turn_timeout_ms: 300,
        droid_stall_timeout_ms: 300,
        max_retry_backoff_ms: 10_000
      )

      issue = %Issue{
        id: "issue-runtime-droid-timeout-retry",
        identifier: "MT-DROID-RETRY",
        title: "Runtime Droid timeout retry",
        state: "In Progress",
        assigned_to_worker: true,
        delegate_id: "agent-1"
      }

      agent_pid =
        spawn(fn ->
          receive do
            :stop -> :ok
          end
        end)

      on_exit(fn ->
        if Process.alive?(agent_pid), do: Process.exit(agent_pid, :kill)
      end)

      ref = make_ref()
      Application.put_env(:symphony_elixir, :memory_tracker_issues, [issue])

      running_entry = %{
        pid: agent_pid,
        ref: ref,
        identifier: issue.identifier,
        issue: issue,
        worker_host: nil,
        workspace_path: workspace,
        runtime_adapter: "droid",
        phase: "implementation",
        status: "running",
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
        retry_attempt: 1,
        started_at: DateTime.utc_now()
      }

      state =
        %Orchestrator.State{
          poll_interval_ms: Config.settings!().polling.interval_ms,
          max_concurrent_agents: Config.settings!().agent.max_concurrent_agents,
          config: Config.settings!(),
          running: %{issue.id => running_entry},
          claimed: MapSet.new([issue.id]),
          retry_attempts: %{},
          completed: MapSet.new(),
          codex_totals: %{input_tokens: 0, output_tokens: 0, total_tokens: 0, seconds_running: 0},
          codex_rate_limits: nil
        }

      assert {:ok, session} = Runtime.start_session(workspace)
      canonical_workspace = session.workspace
      {:ok, update_agent} = Agent.start_link(fn -> [] end)

      on_exit(fn ->
        if Process.alive?(update_agent), do: Agent.stop(update_agent)
      end)

      assert {:error, {:droid_timeout, 300}} =
               Runtime.run_turn(session, "prompt", issue,
                 attempt: 2,
                 on_message: fn update ->
                   Agent.update(update_agent, &[update | &1])
                   send(self(), {:droid_update, update})
                 end
               )

      wait_for_pid_file!(child_pid_file)

      assert_receive {:droid_update,
                      %{
                        event: :turn_timed_out,
                        timeout_reason: "droid timed out after 300ms",
                        execution_identity: %{issue_identifier: "MT-DROID-RETRY"},
                        branch: "gp-agent/MT-DROID-RETRY"
                      }},
                     1_000

      updates = Agent.get(update_agent, &Enum.reverse/1)

      state_after_timeout =
        Enum.reduce(updates, state, fn update, state_acc ->
          {:noreply, updated_state} = Orchestrator.handle_info({:codex_worker_update, issue.id, update}, state_acc)
          updated_state
        end)

      assert %{
               timeout_reason: "droid timed out after 300ms",
               status: "timed_out",
               execution_identity: %{issue_identifier: "MT-DROID-RETRY"},
               branch: "gp-agent/MT-DROID-RETRY",
               ref: ^ref
             } = state_after_timeout.running[issue.id]

      {:noreply, state} =
        Orchestrator.handle_info(
          {:DOWN, ref, :process, agent_pid, {%RuntimeError{message: "Agent run failed: {:droid_timeout, 300}"}, []}},
          state_after_timeout
        )

      if is_reference(state.retry_attempts[issue.id].timer_ref) do
        Process.cancel_timer(state.retry_attempts[issue.id].timer_ref)
      end

      assert %{
               attempt: 2,
               identifier: "MT-DROID-RETRY",
               status: "timed_out",
               timeout_reason: "droid timed out after 300ms",
               failure_reason: nil,
               workspace_path: retry_workspace_path,
               runtime_adapter: "droid",
               model_id: "custom:CLIProxyAPI-Codex-GPT-5.5-0",
               log_path: log_path,
               duration_ms: duration_ms,
               droid_command: "droid",
               droid_argv: [
                 "exec",
                 "--cwd",
                 ^canonical_workspace,
                 "--output-format",
                 "json" | _
               ],
               execution_identity: %{
                 whoami: whoami,
                 pwd: ^canonical_workspace,
                 issue_identifier: "MT-DROID-RETRY"
               },
               branch: "gp-agent/MT-DROID-RETRY"
             } = state.retry_attempts[issue.id]

      assert Path.expand(retry_workspace_path) == Path.expand(workspace)
      assert whoami != ""
      assert is_integer(duration_ms)
      assert String.ends_with?(log_path, ".log")

      {:reply, snapshot, _state} = Orchestrator.handle_call(:snapshot, {self(), make_ref()}, state)

      snapshot_server_name = Module.concat(__MODULE__, :RealTimeoutRetrySnapshot)

      {:ok, snapshot_pid} =
        StaticSnapshotOrchestrator.start_link(name: snapshot_server_name, snapshot: snapshot)

      on_exit(fn ->
        if Process.alive?(snapshot_pid), do: GenServer.stop(snapshot_pid, :normal)
      end)

      assert {:ok, issue_payload} = Presenter.issue_payload("MT-DROID-RETRY", snapshot_server_name, 5_000)
      assert issue_payload.status == "timed_out"
      assert issue_payload.timeout_reason == "droid timed out after 300ms"
      assert issue_payload.retry.status == "timed_out"
      assert issue_payload.retry.execution_identity.issue_identifier == "MT-DROID-RETRY"
      assert issue_payload.retry.branch == "gp-agent/MT-DROID-RETRY"
      assert issue_payload.retry.log_reference.path == log_path
    after
      cleanup_pid_file(child_pid_file)
      cleanup_pid_file(droid_pid_file)
      File.rm_rf(test_root)
    end
  end

  test "droid runtime SSH timeout cleanup terminates remote process tree without touching unrelated pids" do
    test_root =
      Path.join(
        System.tmp_dir!(),
        "symphony-elixir-runtime-droid-ssh-timeout-#{System.unique_integer([:positive])}"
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
      trace_file = Path.join(test_root, "ssh.trace")
      fake_ssh = Path.join(test_root, "ssh")
      workspace_root = Path.join(test_root, "remote-workspaces")
      workspace = Path.join(workspace_root, "DEV-241")

      File.mkdir_p!(test_root)
      File.mkdir_p!(workspace)
      System.put_env("PATH", test_root <> ":" <> (previous_path || ""))
      System.delete_env("SYMPHONY_SSH_CONFIG")

      {sentinel_output, 0} =
        System.cmd("sh", [
          "-c",
          "(trap '' HUP TERM; while true; do sleep 1; done) >/dev/null 2>&1 & printf '%s\\n' \"$!\""
        ])

      sentinel_pid = String.trim(sentinel_output)
      File.write!(sentinel_pid_file, sentinel_pid)
      assert_process_alive_eventually(sentinel_pid)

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

      normalized="$(printf '%s' "$last_arg" | sed "s/'\\"'\\"'/'/g")"
      pid_file="$(printf '%s' "$normalized" | sed -n "s/.*droid_pid_file='\\\\([^']*\\\\)'.*/\\\\1/p")"
      session_id="$(printf '%s' "$normalized" | sed -n "s/.*SYMPHONY_RUN_ID='\\\\([^']*\\\\)'.*/\\\\1/p")"

      mkdir -p "$(dirname "$pid_file")"
      (
        sh -c 'trap "" HUP TERM
        (trap "" HUP TERM; while true; do sleep 1; done) &
        printf "%s\\n" "$!" > "$1"
        wait' droid-remote-parent "#{child_pid_file}" &
        parent_pid="$!"
        printf '%s\\n' "$parent_pid" > "#{parent_pid_file}"
        printf '%s\\n%s\\n' "$parent_pid" "$session_id" > "$pid_file"
      ) >/dev/null 2>&1

      printf '%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' '__SYMPHONY_DROID_IDENTITY__' 'gp-agent' '/Users/gp-agent' '#{workspace}' '/Users/gp-agent/.local/bin:/usr/bin' '11' 'DEV-241' "$session_id" '/Users/gp-agent/.local/bin/droid' 'gp-agent'
      printf '%s\\t%s\\n' '__SYMPHONY_DROID_BRANCH__' 'gp-agent/DEV-241'

      i=0
      while { [ ! -s "#{parent_pid_file}" ] || [ ! -s "#{child_pid_file}" ]; } && [ "$i" -lt 50 ]; do
        i=$((i + 1))
        sleep 0.05
      done

      while true; do
        sleep 1
      done
      """)

      File.chmod!(fake_ssh, 0o755)

      write_workflow_file!(Workflow.workflow_file_path(),
        runtime_adapter: "droid",
        workspace_root: workspace_root,
        worker_ssh_hosts: ["gp-agent@localhost"],
        droid_command: "droid",
        droid_turn_timeout_ms: 500,
        droid_stall_timeout_ms: 500
      )

      issue = %Issue{
        id: "issue-dev-241-timeout",
        identifier: "DEV-241",
        title: "Droid SSH timeout",
        state: "In Progress",
        assigned_to_worker: true
      }

      assert {:ok, session} = Runtime.start_session(workspace, worker_host: "gp-agent@localhost")

      assert {:error, {:droid_timeout, 500}} =
               Runtime.run_turn(session, "prompt", issue, on_message: fn update -> send(self(), {:droid_update, update}) end)

      parent_pid = wait_for_pid_file!(parent_pid_file)
      child_pid = wait_for_pid_file!(child_pid_file)

      assert_receive {:droid_update,
                      %{
                        event: :turn_timed_out,
                        worker_host: "gp-agent@localhost",
                        timeout_reason: "droid timed out after 500ms",
                        execution_identity: %{
                          whoami: "gp-agent",
                          process_owner: "gp-agent",
                          issue_identifier: "DEV-241"
                        },
                        branch: "gp-agent/DEV-241"
                      }},
                     1_000

      refute_process_alive_eventually(child_pid)
      refute_process_alive_eventually(parent_pid)
      assert process_alive?(sentinel_pid)

      trace = File.read!(trace_file)
      assert trace =~ "gp-agent@localhost bash -lc"
      assert trace =~ "__SYMPHONY_DROID_REMOTE_CLEANUP__"
      assert trace =~ ".pid"
    after
      cleanup_pid_file(sentinel_pid_file)
      cleanup_pid_file(child_pid_file)
      cleanup_pid_file(parent_pid_file)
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

  defp jsonrpc_stdin_frames(trace) when is_binary(trace) do
    trace
    |> String.split("\n", trim: true)
    |> Enum.filter(&String.starts_with?(&1, "STDIN:"))
    |> Enum.map(fn line ->
      line
      |> String.trim_leading("STDIN:")
      |> Jason.decode!()
    end)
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
end

defmodule SymphonyElixir.Config do
  @moduledoc """
  Runtime configuration loaded from `WORKFLOW.md`.
  """

  alias SymphonyElixir.Config.Schema
  alias SymphonyElixir.Workflow

  @default_prompt_template """
  You are working on a Linear issue.

  Identifier: {{ issue.identifier }}
  Title: {{ issue.title }}

  Body:
  {% if issue.description %}
  {{ issue.description }}
  {% else %}
  No description provided.
  {% endif %}
  """

  @type codex_runtime_settings :: %{
          approval_policy: String.t() | map(),
          thread_sandbox: String.t(),
          turn_sandbox_policy: map()
        }
  @type droid_runtime_settings :: %{
          command: String.t(),
          model: String.t(),
          auto: String.t(),
          turn_timeout_ms: pos_integer(),
          read_timeout_ms: pos_integer(),
          stall_timeout_ms: non_neg_integer(),
          mission: boolean(),
          worker_model: String.t(),
          validator_model: String.t(),
          spec_model: String.t(),
          plan_approval: String.t()
        }
  @type runtime_adapter :: String.t()

  @spec settings() :: {:ok, Schema.t()} | {:error, term()}
  def settings do
    case Workflow.current_status() do
      {:ok, %{workflow: %{config: config}, reload_error: nil}} when is_map(config) ->
        Schema.parse(config)

      {:ok, %{workflow: nil, reload_error: reason}} ->
        {:error, reason || :missing_valid_workflow_config}

      {:ok, %{reload_error: reason}} ->
        {:error, reason}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @spec settings!() :: Schema.t()
  def settings! do
    case settings() do
      {:ok, settings} ->
        settings

      {:error, reason} ->
        raise ArgumentError, message: format_config_error(reason)
    end
  end

  @spec max_concurrent_agents_for_state(term()) :: pos_integer()
  def max_concurrent_agents_for_state(state_name) when is_binary(state_name) do
    config = settings!()

    Map.get(
      config.agent.max_concurrent_agents_by_state,
      Schema.normalize_issue_state(state_name),
      config.agent.max_concurrent_agents
    )
  end

  def max_concurrent_agents_for_state(_state_name), do: settings!().agent.max_concurrent_agents

  @spec codex_turn_sandbox_policy(Path.t() | nil) :: map()
  def codex_turn_sandbox_policy(workspace \\ nil) do
    case Schema.resolve_runtime_turn_sandbox_policy(settings!(), workspace) do
      {:ok, policy} ->
        policy

      {:error, reason} ->
        raise ArgumentError, message: "Invalid codex turn sandbox policy: #{inspect(reason)}"
    end
  end

  @spec workflow_prompt() :: String.t()
  def workflow_prompt do
    case Workflow.current() do
      {:ok, %{prompt_template: prompt}} ->
        if String.trim(prompt) == "", do: @default_prompt_template, else: prompt

      _ ->
        @default_prompt_template
    end
  end

  @spec runtime_adapter() :: runtime_adapter()
  def runtime_adapter do
    settings!().runtime.adapter
  end

  @spec server_port() :: non_neg_integer() | nil
  def server_port do
    case Application.get_env(:symphony_elixir, :server_port_override) do
      port when is_integer(port) and port >= 0 -> port
      _ -> server_port_from_settings()
    end
  end

  @spec server_host() :: String.t()
  def server_host do
    case settings() do
      {:ok, settings} -> settings.server.host || "127.0.0.1"
      {:error, _reason} -> "127.0.0.1"
    end
  end

  @spec validate!() :: :ok | {:error, term()}
  def validate! do
    with {:ok, settings} <- settings() do
      validate(settings)
    end
  end

  @spec validate(Schema.t()) :: :ok | {:error, term()}
  def validate(%Schema{} = settings), do: validate_semantics(settings)

  @spec format_config_error(term()) :: String.t()
  def format_config_error(reason) do
    case reason do
      {:invalid_workflow_config, message} ->
        "Invalid WORKFLOW.md config: #{message}"

      {:missing_workflow_file, path, raw_reason} ->
        "Missing WORKFLOW.md at #{path}: #{inspect(raw_reason)}"

      {:workflow_parse_error, raw_reason} ->
        "Failed to parse WORKFLOW.md: #{inspect(raw_reason)}"

      :workflow_front_matter_not_a_map ->
        "Failed to parse WORKFLOW.md: workflow front matter must decode to a map"

      other ->
        "Invalid WORKFLOW.md config: #{inspect(other)}"
    end
  end

  @spec codex_runtime_settings(Path.t() | nil, keyword()) ::
          {:ok, codex_runtime_settings()} | {:error, term()}
  def codex_runtime_settings(workspace \\ nil, opts \\ []) do
    with {:ok, settings} <- settings() do
      with {:ok, turn_sandbox_policy} <-
             Schema.resolve_runtime_turn_sandbox_policy(settings, workspace, opts) do
        {:ok,
         %{
           approval_policy: settings.codex.approval_policy,
           thread_sandbox: settings.codex.thread_sandbox,
           turn_sandbox_policy: turn_sandbox_policy
         }}
      end
    end
  end

  @spec droid_runtime_settings() :: {:ok, droid_runtime_settings()} | {:error, term()}
  def droid_runtime_settings do
    with {:ok, settings} <- settings(),
         :ok <- validate_droid_model(settings.droid.model),
         :ok <- validate_droid_model(settings.droid.worker_model),
         :ok <- validate_droid_model(settings.droid.validator_model),
         :ok <- validate_droid_model(settings.droid.spec_model) do
      {:ok,
       %{
         command: settings.droid.command,
         model: settings.droid.model,
         auto: settings.droid.auto,
         turn_timeout_ms: settings.droid.turn_timeout_ms,
         read_timeout_ms: settings.droid.read_timeout_ms,
         stall_timeout_ms: settings.droid.stall_timeout_ms,
         mission: settings.droid.mission,
         worker_model: settings.droid.worker_model,
         validator_model: settings.droid.validator_model,
         spec_model: settings.droid.spec_model,
         plan_approval: settings.droid.plan_approval
       }}
    end
  end

  @spec runtime_stall_timeout_ms() :: non_neg_integer()
  def runtime_stall_timeout_ms do
    settings = settings!()

    case settings.runtime.adapter do
      "droid" -> settings.droid.stall_timeout_ms
      _ -> settings.codex.stall_timeout_ms
    end
  end

  defp validate_semantics(settings) do
    with :ok <- validate_tracker_semantics(settings) do
      validate_runtime_semantics(settings)
    end
  end

  defp validate_tracker_semantics(settings) do
    cond do
      is_nil(settings.tracker.kind) ->
        {:error, :missing_tracker_kind}

      settings.tracker.kind not in ["linear", "memory"] ->
        {:error, {:unsupported_tracker_kind, settings.tracker.kind}}

      settings.tracker.kind == "linear" and not is_binary(settings.tracker.api_key) ->
        {:error, :missing_linear_api_token}

      settings.tracker.kind == "linear" and
          not (present_string?(settings.tracker.project_slug) or present_string?(settings.tracker.team_key)) ->
        {:error, :missing_linear_issue_scope}

      true ->
        :ok
    end
  end

  defp validate_runtime_semantics(settings) do
    cond do
      not present_string?(settings.runtime.adapter) ->
        {:error, :missing_runtime_adapter}

      settings.runtime.adapter not in ["codex", "droid"] ->
        {:error, {:unsupported_runtime_adapter, settings.runtime.adapter}}

      settings.runtime.adapter == "droid" ->
        validate_droid_model(settings.droid.model)

      true ->
        :ok
    end
  end

  defp present_string?(value) when is_binary(value), do: String.trim(value) != ""
  defp present_string?(_value), do: false

  defp validate_droid_model(model) when is_binary(model) do
    if String.starts_with?(String.trim(model), "custom:CLIProxyAPI-") do
      :ok
    else
      {:error, {:invalid_droid_model, model}}
    end
  end

  defp validate_droid_model(_model), do: {:error, :missing_droid_model}

  defp server_port_from_settings do
    case settings() do
      {:ok, settings} -> settings.server.port
      {:error, _reason} -> nil
    end
  end
end

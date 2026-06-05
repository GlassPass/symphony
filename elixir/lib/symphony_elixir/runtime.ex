defmodule SymphonyElixir.Runtime do
  @moduledoc """
  Generic agent runtime boundary.

  Runtime selection is intentionally centralized here so workflow config chooses a
  concrete adapter before any agent process is spawned.
  """

  alias SymphonyElixir.Config
  alias SymphonyElixir.Runtime.{Codex, Droid}

  @type adapter_name :: String.t()
  @type session :: map()

  @spec adapter_name() :: adapter_name()
  def adapter_name do
    Config.runtime_adapter()
  end

  @spec adapter_module() :: module()
  def adapter_module do
    adapter_module(adapter_name())
  end

  @spec adapter_module(adapter_name()) :: module()
  def adapter_module("codex"), do: Codex
  def adapter_module("droid"), do: Droid

  def adapter_module(adapter) when is_binary(adapter) do
    raise ArgumentError, "Unsupported runtime adapter: #{inspect(adapter)}"
  end

  @spec start_session(Path.t(), keyword()) :: {:ok, session()} | {:error, term()}
  def start_session(workspace, opts \\ []) do
    adapter = adapter_from_opts(opts)
    adapter.start_session(workspace, opts)
  end

  @spec run_turn(session(), String.t(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def run_turn(session, prompt, issue, opts \\ []) do
    adapter = adapter_from_opts(opts, session)
    adapter.run_turn(session, prompt, issue, opts)
  end

  @spec stop_session(session(), keyword()) :: :ok
  def stop_session(session, opts \\ []) do
    adapter = adapter_from_opts(opts, session)
    adapter.stop_session(session)
  end

  defp adapter_from_opts(opts) do
    Keyword.get(opts, :adapter_module) || adapter_module()
  end

  defp adapter_from_opts(opts, session) do
    Keyword.get(opts, :adapter_module) || adapter_module(session_adapter_name(session))
  end

  defp session_adapter_name(%{runtime_adapter: adapter}) when is_binary(adapter), do: adapter
  defp session_adapter_name(_session), do: adapter_name()
end

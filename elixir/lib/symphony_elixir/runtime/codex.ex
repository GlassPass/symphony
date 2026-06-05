defmodule SymphonyElixir.Runtime.Codex do
  @moduledoc false

  alias SymphonyElixir.Codex.AppServer

  @type session :: AppServer.session()

  @spec start_session(Path.t(), keyword()) :: {:ok, session()} | {:error, term()}
  def start_session(workspace, opts \\ []) do
    with {:ok, session} <- AppServer.start_session(workspace, opts) do
      {:ok, Map.put(session, :runtime_adapter, "codex")}
    end
  end

  @spec run_turn(session(), String.t(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def run_turn(session, prompt, issue, opts \\ []) do
    opts =
      Keyword.update(opts, :on_message, &default_on_message/1, fn on_message ->
        fn message -> on_message.(annotate_message(message)) end
      end)

    AppServer.run_turn(session, prompt, issue, opts)
  end

  @spec stop_session(session()) :: :ok
  def stop_session(session), do: AppServer.stop_session(session)

  defp annotate_message(message) when is_map(message) do
    Map.put_new(message, :runtime_adapter, "codex")
  end

  defp annotate_message(message), do: message

  defp default_on_message(_message), do: :ok
end

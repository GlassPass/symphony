defmodule SymphonyElixir.Runtime.Droid do
  @moduledoc false

  @type session :: %{
          runtime_adapter: String.t(),
          workspace: Path.t(),
          worker_host: String.t() | nil
        }

  @spec start_session(Path.t(), keyword()) :: {:ok, session()} | {:error, term()}
  def start_session(workspace, opts \\ []) do
    if is_binary(workspace) do
      {:ok,
       %{
         runtime_adapter: "droid",
         workspace: workspace,
         worker_host: Keyword.get(opts, :worker_host)
       }}
    else
      {:error, {:invalid_runtime_workspace, workspace}}
    end
  end

  @spec run_turn(session(), String.t(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def run_turn(%{workspace: workspace} = session, _prompt, issue, opts \\ []) do
    on_message = Keyword.get(opts, :on_message, &default_on_message/1)
    session_id = droid_session_id(issue)

    metadata = %{
      event: :session_started,
      timestamp: DateTime.utc_now(),
      runtime_adapter: "droid",
      session_id: session_id,
      workspace_path: workspace,
      worker_host: Map.get(session, :worker_host)
    }

    on_message.(metadata)

    reason = {
      :droid_runtime_not_implemented,
      "Droid Exec adapter is provided by the dedicated Droid runtime feature"
    }

    on_message.(
      Map.merge(metadata, %{
        event: :turn_failed,
        timestamp: DateTime.utc_now(),
        reason: reason
      })
    )

    {:error, reason}
  end

  @spec stop_session(session()) :: :ok
  def stop_session(_session), do: :ok

  defp droid_session_id(%{identifier: identifier}) when is_binary(identifier) and identifier != "" do
    "droid-#{identifier}-#{System.unique_integer([:positive])}"
  end

  defp droid_session_id(%{id: issue_id}) when is_binary(issue_id) and issue_id != "" do
    "droid-#{issue_id}-#{System.unique_integer([:positive])}"
  end

  defp droid_session_id(_issue) do
    "droid-#{System.unique_integer([:positive])}"
  end

  defp default_on_message(_message), do: :ok
end

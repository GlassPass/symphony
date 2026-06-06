defmodule SymphonyElixir.WorkflowStore do
  @moduledoc """
  Caches the last known good workflow and reloads it when `WORKFLOW.md` changes.
  """

  use GenServer
  require Logger

  alias SymphonyElixir.Workflow

  @poll_interval_ms 1_000

  defmodule State do
    @moduledoc false

    defstruct [:path, :stamp, :workflow, :reload_error]
  end

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @spec current() :: {:ok, Workflow.loaded_workflow()} | {:error, term()}
  def current do
    case Process.whereis(__MODULE__) do
      pid when is_pid(pid) ->
        GenServer.call(__MODULE__, :current)

      _ ->
        Workflow.load()
    end
  end

  @spec status() :: {:ok, %{workflow: Workflow.loaded_workflow() | nil, reload_error: term() | nil}} | {:error, term()}
  def status do
    case Process.whereis(__MODULE__) do
      pid when is_pid(pid) ->
        GenServer.call(__MODULE__, :status)

      _ ->
        case Workflow.load() do
          {:ok, workflow} -> {:ok, %{workflow: workflow, reload_error: nil}}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  @spec force_reload() :: :ok | {:error, term()}
  def force_reload do
    case Process.whereis(__MODULE__) do
      pid when is_pid(pid) ->
        GenServer.call(__MODULE__, :force_reload)

      _ ->
        case Workflow.load() do
          {:ok, _workflow} -> :ok
          {:error, reason} -> {:error, reason}
        end
    end
  end

  @impl true
  def init(_opts) do
    path = Workflow.workflow_file_path()

    case load_state(path) do
      {:ok, state} ->
        schedule_poll()
        {:ok, state}

      {:error, reason} ->
        log_reload_error(path, reason, false)
        schedule_poll()
        {:ok, load_error_state(path, reason)}
    end
  end

  @impl true
  def handle_call(:current, _from, %State{} = state) do
    case reload_state(state) do
      {:ok, new_state} ->
        {:reply, current_reply(new_state), new_state}

      {:error, _reason, new_state} ->
        {:reply, current_reply(new_state), new_state}
    end
  end

  def handle_call(:status, _from, %State{} = state) do
    {reply, new_state} =
      case reload_state(state) do
        {:ok, new_state} ->
          {{:ok, %{workflow: new_state.workflow, reload_error: nil}}, new_state}

        {:error, _reason, new_state} ->
          {{:ok, %{workflow: new_state.workflow, reload_error: new_state.reload_error}}, new_state}
      end

    {:reply, reply, new_state}
  end

  def handle_call(:force_reload, _from, %State{} = state) do
    case reload_path(Workflow.workflow_file_path(), state) do
      {:ok, new_state} ->
        {:reply, :ok, new_state}

      {:error, reason, new_state} ->
        {:reply, {:error, reason}, new_state}
    end
  end

  @impl true
  def handle_info(:poll, %State{} = state) do
    schedule_poll()

    case reload_state(state) do
      {:ok, new_state} -> {:noreply, new_state}
      {:error, _reason, new_state} -> {:noreply, new_state}
    end
  end

  defp schedule_poll do
    Process.send_after(self(), :poll, @poll_interval_ms)
  end

  defp reload_state(%State{} = state) do
    path = Workflow.workflow_file_path()

    if path != state.path do
      reload_path(path, state)
    else
      reload_current_path(path, state)
    end
  end

  defp reload_path(path, state) do
    case load_state(path) do
      {:ok, new_state} ->
        {:ok, new_state}

      {:error, reason} ->
        log_reload_error(path, reason, cached_workflow?(state))
        {:error, reason, %{state | reload_error: reason}}
    end
  end

  defp reload_current_path(path, %State{workflow: nil} = state), do: reload_path(path, state)

  defp reload_current_path(path, state) do
    case current_stamp(path) do
      {:ok, stamp} when stamp == state.stamp ->
        {:ok, state}

      {:ok, _stamp} ->
        reload_path(path, state)

      {:error, reason} ->
        log_reload_error(path, reason, cached_workflow?(state))
        {:error, reason, %{state | reload_error: reason}}
    end
  end

  defp load_state(path) do
    with {:ok, workflow} <- Workflow.load(path),
         {:ok, stamp} <- current_stamp(path) do
      {:ok, %State{path: path, stamp: stamp, workflow: workflow, reload_error: nil}}
    else
      {:error, reason} ->
        {:error, reason}
    end
  end

  defp current_stamp(path) when is_binary(path) do
    with {:ok, stat} <- File.stat(path, time: :posix),
         {:ok, content} <- File.read(path) do
      {:ok, {stat.mtime, stat.size, :erlang.phash2(content)}}
    else
      {:error, reason} -> {:error, reason}
    end
  end

  defp load_error_state(path, reason) do
    %State{path: path, stamp: nil, workflow: nil, reload_error: reason}
  end

  defp current_reply(%State{workflow: nil, reload_error: reason}) do
    {:error, reason || :missing_valid_workflow_config}
  end

  defp current_reply(%State{workflow: workflow}), do: {:ok, workflow}

  defp cached_workflow?(%State{workflow: workflow}), do: is_map(workflow)

  defp log_reload_error(path, reason, true) do
    Logger.error("Failed to reload workflow path=#{path} reason=#{inspect(reason)}; keeping last known good configuration")
  end

  defp log_reload_error(path, reason, false) do
    Logger.error("Failed to reload workflow path=#{path} reason=#{inspect(reason)}; no valid cached configuration is available")
  end
end

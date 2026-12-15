defmodule Craft.Consensus.State.LeaderState do
  alias Craft.Consensus.State
  alias Craft.Consensus.State.LeaderState.QuorumStatus
  alias Craft.Consensus.State.LeaderState.CongestionControl
  alias Craft.Consensus.State.Members
  alias Craft.Leases
  alias Craft.Leases.Lease
  alias Craft.Log.MembershipEntry
  alias Craft.Machine
  alias Craft.MemberCache
  alias Craft.Persistence
  alias Craft.Message.AppendEntries
  alias Craft.Message.InstallSnapshot
  alias Craft.SnapshotServer.SnapshotTransfer

  require Logger

  import Craft.Tracing, only: [logger_metadata: 2]

  defstruct [
    :next_indices,
    :match_indices,
    :membership_change,
    :leadership_transfer,
    :quorum_status,
    :congestion_control,
    :waiting_for_lease,
    commit_index: 0,
    snapshot_transfers: %{}
  ]

  defmodule MembershipChange do
    # action: :add | :remove
    defstruct [:action, :node, :log_index]
  end


  defmodule LeadershipTransfer do
    defstruct [
      :from, # {pid, ref}, from Consensus.cast, for transmission to the new leader via AppendEntries
      :candidate
    ]

    def new(transfer_to, from) do
      %__MODULE__{candidate: transfer_to, from: from}
    end

    def new(%State{} = state) do
      %__MODULE__{
        candidate: Enum.random(state.members.voting_nodes),
        from: :internal
      }
    end
  end

  # FIXME: if config_change_in_progress, reconstruct :membership_change?
  # this may need to happen after new leader figures out the commit index
  # may need to have stored the :membership_change in the MembershipEntry
  def new(%State{} = state) do
    next_index = Persistence.latest_index(state.persistence) + 1
    next_indices = state.members |> Members.other_nodes() |> Map.new(&{&1, next_index})
    match_indices = state.members |> Members.other_nodes() |> Map.new(&{&1, 0})

    %__MODULE__{
      next_indices: next_indices,
      match_indices: match_indices,
      quorum_status: QuorumStatus.new(),
      congestion_control: CongestionControl.new()
    }
  end

  def config_change_in_progress?(%State{} = state) do
    state.persistence
    |> Persistence.fetch_from(state.leader_state.commit_index + 1)
    |> Enum.any?(fn
      %MembershipEntry{} -> true
      _ -> false
    end)
  end

  def add_node(%State{} = state, node, log_index) do
    next_index = Persistence.latest_index(state.persistence) + 1
    next_indices = Map.put(state.leader_state.next_indices, node, next_index)
    match_indices = Map.put(state.leader_state.match_indices, node, 0)

    membership_change = %MembershipChange{action: :add, node: node, log_index: log_index}

    leader_state =
      %{
        state.leader_state |
        next_indices: next_indices,
        match_indices: match_indices,
        membership_change: membership_change
      }

    %{state | members: Members.add_member(state.members, node), leader_state: leader_state}
  end

  def remove_node(%State{} = state, node, log_index) do
    next_indices = Map.delete(state.leader_state.next_indices, node)
    match_indices = Map.delete(state.leader_state.match_indices, node)

    membership_change = %MembershipChange{action: :remove, node: node, log_index: log_index}

    snapshot_transfers = Map.delete(state.leader_state.snapshot_transfers, node)

    leader_state =
      %{
        state.leader_state |
        next_indices: next_indices,
        match_indices: match_indices,
        membership_change: membership_change,
        snapshot_transfers: snapshot_transfers
      }

    %{state | members: Members.remove_member(state.members, node), leader_state: leader_state}
  end

  def handle_append_entries_results(%State{} = state, %AppendEntries.Results{} = results) do
    {handle_results?, quorum_info, _follower_lagging?, state} =
      if Members.can_vote?(state.members, results.from) do
        QuorumStatus.heartbeat_response_received(state, results)
      else
        # TODO: support non-voting followers properly
        {true, false, false, state}
      end

    state =
      if handle_results? do
        do_handle_append_entries_results(state, results)
      else
        state
      end

    MemberCache.leader_update(state)

    case quorum_info do
      {true, lease_expires_at} ->
        Logger.debug("quorum reached", logger_metadata(state, trace: :quorum_reached))

        if state.lease_expires_at && !state.leader_state.waiting_for_lease do
          case Leases.get(state.name) do
            {:ok, %Lease{expires_at: ^lease_expires_at}} ->
              :noop

            _ ->
              Leases.update(state, lease_expires_at)
          end
        end

        Machine.quorum_reached(state, state.leader_state.commit_index)

      {false, _} ->
        :noop

      false ->
        :noop
    end

    state
  end

  defp do_handle_append_entries_results(%State{} = state, %AppendEntries.Results{success: true} = results) do
    # avoid work when no follower log appends took place (i.e. a heartbeat that doesnt append anything)
    if results.latest_index > state.leader_state.match_indices[results.from] do
      state = put_in(state.leader_state.match_indices[results.from], results.latest_index)
      state = put_in(state.leader_state.next_indices[results.from], results.latest_index + 1)
      # find the highest uncommitted match index shared by a majority of servers
      #
      # when we become leader, match indexes work their way up from zero non-uniformly
      # so it's entirely possible that we don't find a quorum of followers with a match index
      # until match indexes work their way up to parity
      #
      # this node (the leader), might not be voting in majorities if it is removing itself
      # from the cluster (section 4.2.2)
      #
      match_indices_for_commitment =
        if Members.this_node_can_vote?(state.members) do
          Map.put(state.leader_state.match_indices, node(), Persistence.latest_index(state.persistence))
        else
          state.leader_state.match_indices
        end

      highest_uncommitted_match_index =
        match_indices_for_commitment
        |> Map.values()
        |> Enum.filter(fn index -> index >= state.leader_state.commit_index end)
        |> Enum.uniq()
        |> Enum.sort()
        |> Enum.reverse()
        |> Enum.find(fn index ->
          num_members_with_index = Enum.count(match_indices_for_commitment, fn {_node, match_index} -> match_index >= index end)

          num_members_with_index >= State.quorum_needed(state)
        end)

      # only bump commit index when the quorum entry is from the current term (section 5.4.2)
      with false <- is_nil(highest_uncommitted_match_index),
           {:ok, entry} <- Persistence.fetch(state.persistence, highest_uncommitted_match_index),
           true <- entry.term == state.current_term do
        put_in(state.leader_state.commit_index, highest_uncommitted_match_index)
      else
        _ ->
          state
      end
    else
      state
    end
  end

  # follower has an entry at the prev_index, but its the wrong term
  defp do_handle_append_entries_results(%State{} = state, %AppendEntries.Results{success: false, conflict_term: conflict_term} = results) when is_integer(conflict_term) do
    # we don't know where we match the follower's log
    state = put_in(state.leader_state.match_indices[results.from], 0)

    case latest_index_for_term(state.persistence, conflict_term) do
      # if we have any entries of their term, start from right after our latest
      {:ok, index} ->
        put_in(state.leader_state.next_indices[results.from], index + 1)

      # otherwise skip that term entirely (jump to where the follower thinks the term started)
      {:error, :no_term} ->
        put_in(state.leader_state.next_indices[results.from], results.conflict_index)

      # we fell off the beginning of our log in the middle of trying to find the earliest entry for the conflict term
      {:error, :needs_snapshot} ->
        if state.machine.__craft_mutable__() do
          create_snapshot_transfer(state, results.from)
        else
          state
        end
    end
  end

  # follower didn't even have the prev_index we sent, its log is too short, start from its last index
  defp do_handle_append_entries_results(%State{} = state, %AppendEntries.Results{success: false} = results) do
    # we don't know where we match the follower's log
    state = put_in(state.leader_state.match_indices[results.from], 0)

    case Persistence.fetch(state.persistence, results.latest_index) do
      {:ok, _entry} ->
        put_in(state.leader_state.next_indices[results.from], results.latest_index + 1)

      :error ->
        if state.machine.__craft_mutable__() do
          create_snapshot_transfer(state, results.from)
        else
          state
        end
    end
  end

  defp latest_index_for_term(persistence, term), do: do_latest_index_for_term(persistence, term, Persistence.latest_index(persistence))

  defp do_latest_index_for_term(persistence, term, index) do
    case Persistence.fetch(persistence, index) do
      {:ok, %{term: ^term}} ->
        {:ok, index}

      {:ok, %{term: t}} when t < term ->
        {:error, :no_term}

      {:ok, _} ->
        do_latest_index_for_term(persistence, term, index - 1)

      :error ->
        {:error, :needs_snapshot}
    end
  end

  def create_snapshot_transfer(%State{leader_state: %__MODULE__{snapshot_transfers: snapshot_transfers}} = state, for_node) when is_map_key(snapshot_transfers, for_node), do: state

  def create_snapshot_transfer(%State{} = state, for_node) do
    {index, {remote_path, files}} = state.snapshot
    snapshot_transfer = SnapshotTransfer.new(remote_path, files)

    snapshot_transfers = Map.put(state.leader_state.snapshot_transfers, for_node, {index, snapshot_transfer})

    put_in(state.leader_state.snapshot_transfers, snapshot_transfers)
  end

  def handle_install_snapshot_results(%State{} = state, %InstallSnapshot.Results{success: false} = results) do
    snapshot_transfers = Map.delete(state.leader_state.snapshot_transfers, results.from)

    leader_state =
      %{
        state.leader_state |
        snapshot_transfers: snapshot_transfers,
        match_indices: Map.put(state.leader_state.match_indices, results.from, Persistence.latest_index(state.persistence)),
        next_indices: Map.put(state.leader_state.next_indices, results.from, 0)
      }

    %{state | leader_state: leader_state}
  end

  def handle_install_snapshot_results(%State{} = state, %InstallSnapshot.Results{success: true} = results) do
    snapshot_transfers = Map.delete(state.leader_state.snapshot_transfers, results.from)

    leader_state =
      %{
        state.leader_state |
        snapshot_transfers: snapshot_transfers,
        match_indices: Map.put(state.leader_state.match_indices, results.from, results.latest_index),
        next_indices: Map.put(state.leader_state.next_indices, results.from, results.latest_index + 1)
      }

    %{state | leader_state: leader_state}
  end

  def needs_snapshot?(%State{} = state, node) do
    state.machine.__craft_mutable__() and not match?({:ok, _}, Persistence.fetch(state.persistence, state.leader_state.next_indices[node] - 1))
  end

  def sending_snapshot?(%State{} = state, node) do
    !!state.leader_state.snapshot_transfers[node]
  end

  def transfer_leadership(%State{} = state) do
    put_in(state.leader_state.leadership_transfer, LeadershipTransfer.new(state))
  end

  def transfer_leadership(%State{} = state, to_member, from \\ nil) do
    put_in(state.leader_state.leadership_transfer, LeadershipTransfer.new(to_member, from))
  end
end

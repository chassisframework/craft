defmodule Craft.ConsensusFollowerTest do
  use ExUnit.Case, async: false

  alias Craft.Consensus
  alias Craft.Consensus.State
  alias Craft.Consensus.State.Members
  alias Craft.Log.CommandEntry
  alias Craft.Message.AppendEntries
  alias Craft.Message.InstallSnapshot
  alias Craft.Message.RequestVote
  alias Craft.Persistence
  alias Craft.Persistence.MapPersistence

  @leader :"leader@localhost"
  @deposed_leader :"deposed@localhost"

  setup do
    name = "follower_test_#{System.unique_integer([:positive])}"

    persistence =
      "follower_test"
      |> Persistence.new(MapPersistence)
      |> Persistence.append(%CommandEntry{term: 1, command: :entry_from_term_1})
      |> Persistence.append(%CommandEntry{term: 2, command: :committed_in_term_2})

    data = %State{
      state: :follower,
      name: name,
      members: Members.new([node(), @leader, @deposed_leader]),
      persistence: persistence,
      current_term: 2,
      leader_id: @leader,
      lease_expires_at: 1_000,
      last_applied: 0,
      notified_machine_of_idleness: false
    }

    [data: data, stale_term: data.current_term - 1]
  end

  describe "receiving a message from an earlier term" do
    test "AppendEntries is rejected", %{data: data, stale_term: stale_term} do
      append_entries =
        %AppendEntries{
          term: stale_term,
          leader_id: @deposed_leader,
          prev_log_index: 1,
          prev_log_term: -1,
          entries: [%CommandEntry{term: stale_term, command: :from_deposed_leader}],
          leader_last_applied: 0,
          lease_expires_at: 5_000
        }
        |> AppendEntries.set_arrived_at()

      assert :keep_state_and_data == Consensus.follower(:cast, append_entries, data)
    end

    test "RequestVote is denied", %{data: data, stale_term: stale_term} do
      request_vote = request_vote(data, term: stale_term, pre_vote: false)

      assert :keep_state_and_data == Consensus.follower(:cast, request_vote, data)
    end

    test "pre-vote RequestVote is denied", %{data: data, stale_term: stale_term} do
      request_vote = request_vote(data, term: stale_term, pre_vote: true)

      assert :keep_state_and_data == Consensus.follower(:cast, request_vote, data)
    end

    test "InstallSnapshot is ignored", %{data: data, stale_term: stale_term} do
      install_snapshot = %InstallSnapshot{
        term: stale_term,
        leader_id: @deposed_leader,
        log_index: 1,
        log_entry: %CommandEntry{term: stale_term, command: :from_deposed_leader},
        snapshot_transfer: nil
      }

      assert :keep_state_and_data == Consensus.follower(:cast, install_snapshot, data)
    end

    test "AppendEntries.Results is ignored", %{data: data, stale_term: stale_term} do
      results = %AppendEntries.Results{term: stale_term, from: @deposed_leader, success: true, latest_index: 1}

      assert :keep_state_and_data == Consensus.follower(:cast, results, data)
    end

    test "RequestVote.Results is ignored", %{data: data, stale_term: stale_term} do
      results = %RequestVote.Results{term: stale_term, from: @deposed_leader, vote_granted: true, pre_vote: false}

      assert :keep_state_and_data == Consensus.follower(:cast, results, data)
    end
  end

  defp request_vote(data, opts) do
    %RequestVote{
      term: Keyword.fetch!(opts, :term),
      candidate_id: @deposed_leader,
      last_log_index: Persistence.latest_index(data.persistence),
      last_log_term: Persistence.latest_term(data.persistence),
      pre_vote: Keyword.fetch!(opts, :pre_vote),
      leadership_transfer: false
    }
  end
end

defmodule Craft.GlobalTimestamp.ClockBound do
  @moduledoc """
    Client for AWS' ClockBound daemon, which provides global clock error bounds via `chronyd`.

    https://github.com/aws/clock-bound
    https://github.com/aws/clock-bound/blob/main/docs/PROTOCOL.md
  """

  alias Craft.GlobalTimestamp
  import Craft.GlobalTimestamp.NativeClock

  @default_mem_path "/var/run/clockbound/shm0"

  # all this silly indirection is just to make testing easier
  def now(read_fun \\ fn -> File.read(Application.get_env(:craft, :clock_bound_shm_path, @default_mem_path)) end, retries \\ 1_000) do
    with {:ok, first_read} <- read_fun.(),
         {:ok, second_read} <- read_fun.() do
      # read twice, to ensure that the segment wasn't undergoing a write during the first read (make sure the generation number doesn't change)
      result =
        if first_read == second_read do
          do_now(first_read)
        else
          {:retry, :segment_undergoing_write}
        end

      case result do
        {:retry, _reason} when retries > 0 ->
          now(read_fun, retries - 1)

        {:retry, reason} ->
          {:error, reason}

      ok_or_error ->
        ok_or_error
      end
    end
  end

  def do_now(
        <<0x414D5A4E :: unsigned-native-32,
          0x43420200 :: unsigned-native-32,
          segment_size :: unsigned-native-32,
          version :: unsigned-native-16,
          generation :: unsigned-native-16,
          as_of_sec :: signed-native-64,
          as_of_nsec :: signed-native-64,
          void_after_sec :: signed-native-64,
          void_after_nsec :: signed-native-64,
          bound :: signed-native-64,
          _disruption_marker :: unsigned-native-64,
          max_drift :: unsigned-native-32,
          clock_status :: signed-native-32,
          _clock_disruption_support :: unsigned-native-8,
          _padding :: binary>> = binary) do
    as_of = timespec_to_nanosecond({as_of_sec, as_of_nsec})
    void_after = timespec_to_nanosecond({void_after_sec, void_after_nsec})

    # sandwich the wall-clock call between two montotonic clock calls, then later verify
    # that they're within the segment's validity window (as_of and void_after)
    monotonic_before = monotonic_time()
    real = :os.system_time(:nanosecond)
    monotonic_after = monotonic_time()

    cond do
      segment_size != byte_size(binary) ->
        {:retry, :incorrect_segment_size}

      generation == 0 ->
        {:retry, :segment_not_initialized}

      rem(generation, 2) != 0 ->
        {:retry, :segment_undergoing_write}

      version != 2 ->
        {:error, :incorrect_segment_version}

      max_drift > 1_000_000_000 ->
        {:error, :max_drift_too_large}

      clock_status != 1 ->
        {:retry, :clock_not_synchronized}

      # the segment is expired (or not yet valid), let's try one more time before bailing out
      monotonic_before < as_of or monotonic_after > void_after ->
        {:retry, :segment_expired_or_not_yet_valid}

      true ->
        # increase the error bound by the maximum drift the clock may have experienced since the clockbound shm was updated
        #
        # max_drift is the number of nanoseconds the clock has drifted per second elapsed
        #
        # adding 999_999_999 causes us to round up, since we need to be conservative
        duration_ns = monotonic_after - as_of
        bound = bound + div(duration_ns * max_drift + 999_999_999, 1_000_000_000)

        earliest = DateTime.from_unix!(real - bound, :nanosecond)
        latest = DateTime.from_unix!(real + bound, :nanosecond)

        {:ok, %GlobalTimestamp{earliest: earliest, latest: latest}}
    end
  end

  def monotonic_time do
    timespec =
      case clock_monotonic_coarse() do
        :error ->
          clock_monotonic()

        timespec ->
          timespec
      end

    timespec_to_nanosecond(timespec)
  end
end

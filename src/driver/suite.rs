//! The two backend-neutral suites of the driver: the ownership law, and one case for each
//! operation of the initial surface. Each case runs on each backend of the driver.
//!
//! # Backends
//!
//! [`Backend::Kernel`] gives each completion to the driver as the kernel posts it to the io_uring
//! ring. [`Backend::Epoll`] gives it as the epoll poller posts it: the poller takes the same
//! entries, and runs each one as a nonblocking call when epoll reports its descriptor ready, and
//! each file entry as a job of a blocking service of the case.
//! [`Backend::Controlled`] runs the backend of the target under `Delivery::Controlled`, the public
//! seam of the completions: io_uring on Linux, kqueue on macOS, and the port on Windows. The
//! driver keeps each completion that the backend posts and gives it at the next turn, after it
//! applied the requests of that turn. So a drop, a cancel, or a close always comes before the
//! completion of its operation, with no dependence on the timing of the kernel. Through
//! `Driver::control`, a case can also hold the completions of one operation, fail or repeat a
//! completion, or fail a registration. The seam supplies inputs only: the table, the harvest, and
//! the stream rules run as with native delivery. A case of another backend that holds an operation
//! selects `Delivery::Controlled` itself.
//!
//! On macOS, `Backend::Kqueue` gives each completion as the kqueue poller posts it: the poller of
//! epoll, with the kqueue selector, and each file entry as a job of a blocking service of the case.
//! A case with a `cfg` of Linux runs only there: the two sends that wait in the driver (see
//! below). A datagram with a segment size has its own case on macOS, because macOS has no
//! segmentation offload.
//!
//! On Windows, `Backend::Iocp` gives each completion as the completion port gives it, where each
//! socket that passes the installed-provider check skips the packet of a call that ends at once.
//! Under `Backend::Controlled`, no socket skips, so each call that does not fail at once ends at
//! its packet. A file never skips packets, and each file operation with no overlapped form runs on
//! a blocking service of the case. Both pin `Config::backend(Backend::Iocp)`, so the file path of
//! IOCP runs on a host that has an I/O ring too. `Backend::IoRing` pins the IoRing backend: the cases of the `files` block run there, with
//! each read, write, and sync of a file as an entry of the ring, and each other file operation,
//! also a hole punch, on a blocking service of the case. On Windows these suites cover TCP, UDP,
//! IPC streams and files. `driver::process::windows_tests` covers pipes, children and console events
//! on IOCP. The cases state where Windows differs. A send goes whole or fails, so it goes in part only at
//! a reset of its connection, and only a close aborts a send that runs: an explicit cancel of it
//! waits for its packet. The two cases
//! of a send that waits in the driver at close and at teardown run only on Linux: the wait queue
//! is in the driver core, and a waiting operation reaches no backend.
//!
//! The suites run on the driver-only surface. The local and the movable I/O types have their own
//! cases on each backend (`local::tests` and `movable::tests`). The close cases also run through
//! the stream types of a task, one body on each of the two surfaces (`movable::tests::surfaces`):
//! on the movable surface, the close ends each operation at its home on another worker.
//!
//! # Forms of a case
//!
//! The body of a case stays beside the code of its surface, and this index gives each body its
//! tests: `<suite>::kernel::<case>`, `<suite>::controlled::<case>`, `<suite>::epoll::<case>`, and
//! `<suite>::registered::<case>`, io_uring with its file table and buffer pool, and `<suite>::single::<case>`,
//! io_uring with one submission for each receive of a stream, on Linux, `<suite>::kqueue::<case>` and `<suite>::controlled::<case>` on macOS, and
//! `<suite>::iocp::<case>`, `<suite>::controlled::<case>`, and, for a file case,
//! `<suite>::io_ring::<case>` on Windows. A case runs once, as `<suite>::once::<case>`, when the
//! seam can change none of its inputs: a refusal makes no completion, and a signal reaches its
//! stream through the wake descriptor of the driver, not through a completion. Two cases run only
//! under controlled delivery on Linux and macOS, as `law::controlled_only::<case>`, because a
//! kernel cannot make them on demand: a late completion with a stale generation, and a cancel
//! result that says that its target already runs.
//!
//! # The ownership law
//!
//! The suite `law` holds the negative paths of the R2 exit, and the forgotten futures, abandoned
//! operations, cancellation, close, and teardown of each resource. Each row of the terminal-event
//! table of the design maps to a case of the suite, or to the reason that it does not apply to the
//! backends of the driver:
//!
//! | Terminal-event row | Case, or the reason that no case applies |
//! | --- | --- |
//! | io_uring, single-completion request | `a_forgotten_future_releases_its_buffer_only_after_the_terminal_completion` |
//! | io_uring, multishot request | `uring::table_tests::a_multishot_operation_releases_at_its_last_completion` checks release. `driver::tests` checks TCP and UDP receives. |
//! | io_uring, zero-copy send | `driver::tests`: `zero_copy_stream_sends_keep_their_order_and_each_release_gives_its_lease_at_its_notice` and `zero_copy_udp_releases_each_lease_at_its_notice_and_close_waits_for_the_last`. For the close of a stream with pending notices, `a_close_with_pending_notices_returns_and_the_peer_reads_each_byte_then_the_end` and `the_drain_limit_resets_a_detached_stream_and_its_notices_release_the_leases` |
//! | epoll, `MSG_ZEROCOPY` send | `law::zero_copy::epoll` checks send results, release notices, close, pressure and reset. `poller::notices` checks wrapping ranges. |
//! | IOCP, initiating call returns `STATUS_PENDING` | `law::iocp` and `law::controlled` run `a_dropped_accept_leaves_its_connection_to_the_next_accept`, `a_cancelled_receive_keeps_its_buffer_until_its_packet` and `a_dropped_write_that_returns_pending_keeps_its_lease_until_its_packet` |
//! | IOCP, immediate return with an error status | On Windows, `a_refused_datagram_ends_its_batch_and_the_report_counts_the_datagrams_before_it`: the stack refuses a datagram above 65507 bytes at once |
//! | IOCP, immediate return with any other status | `a_dropped_receive_leaves_its_bytes_to_the_next_receives_in_order` covers success. `an_immediate_warning_obeys_the_socket_packet_mode` checks the warning decision with fixed inputs. `a_datagram_warning_ends_at_the_event_windows_delivers` records the native return and packet in both modes. `an_oversized_datagram_gives_the_truncation_outcome` checks the bytes and the single release |
//! | Windows IoRing | On Windows, `law::io_ring`: `a_dropped_write_that_returns_pending_keeps_its_lease_until_its_packet`, whose write ends at its completion queue entry, which the packet of the ring brings, and `two_reads_started_in_one_turn_each_end_with_their_bytes`, whose two entries end in one drain of the completion queue |
//! | Windows Registered I/O | `law::rio` checks TCP and addressed UDP, dropped and forgotten receives, close before the error entry, and pool retirement. |
//! | epoll and kqueue readiness operations | On epoll, each case of `law::epoll`, for example `a_forgotten_future_releases_its_buffer_only_after_the_terminal_completion`. On kqueue, each case of `law::kqueue`, for example `a_dropped_receive_leaves_its_bytes_to_the_next_receives_in_order` |
//! | The blocking service | `a_dropped_spawn_ends_at_the_return_of_its_job_and_its_child_ends_by_its_policy`. Before Linux 6.9, also the length change of the operation suite. On epoll and kqueue, each file case, for example `a_dropped_write_changes_the_file_and_keeps_its_lease_until_its_completion`. On IOCP, each file case that opens, syncs, or changes the length or the space of a file, and on IoRing each one that opens, changes the length or the space, or punches a hole |
//! | Child wait | `a_dropped_wait_and_child_leave_no_zombie_after_the_exit` |
//!
//! A cancel result is not a terminal event: `law::controlled_only` and the table cases show it, with
//! each cancel result and a completion after "not found" (`table::tests` and
//! `uring::table_tests`).
//!
//! # The operations
//!
//! The suite `operation` holds one case or more for each operation of the initial surface. A
//! case of `law` that already does an operation is its case, and this index does not give it a
//! second test.
//!
//! - File
//!   - Open with an explicit cache mode and direct I/O:
//!     `a_misaligned_direct_io_buffer_refuses_before_submission`.
//!   - Positional reads and writes (`law`):
//!     `a_short_read_gives_its_exact_extent_and_the_exact_read_reports_incomplete_progress` and
//!     `a_dropped_write_changes_the_file_and_keeps_its_lease_until_its_completion`.
//!   - Vectored reads and writes: `vectored_writes_and_reads_keep_the_order_of_their_regions` and
//!     `a_vectored_write_and_read_of_many_regions_make_progress`.
//!   - Inspect and change the length:
//!     `a_length_change_runs_on_the_ring_from_linux_6_9_and_on_the_blocking_service_before`.
//!   - Preallocation: `a_preallocation_keeps_or_extends_the_length_and_allocates_its_blocks` and
//!     `a_write_after_the_end_of_an_extending_allocation_keeps_each_byte`.
//!   - Hole punching: `a_punched_hole_reads_as_zeros_keeps_the_length_and_frees_its_blocks` and
//!     `an_unaligned_hole_reads_as_zeros_and_the_bytes_around_it_stay`.
//!   - Sync, rename, unlink, directory open and sync, and close:
//!     `a_rename_an_unlink_and_a_directory_sync_complete`. Group commit (`law`):
//!     `a_sync_that_starts_during_a_flush_waits_for_the_next_one`.
//!   - An open, a rename, and the device of a file in a held directory, on Linux and macOS:
//!     `an_open_and_a_rename_in_a_held_directory_follow_the_directory_not_its_path`.
//!   - A file and a directory of another driver: `a_file_of_another_driver_refuses_before_each_other_check`.
//!   - The native NVMe path of the device of a file, on Windows:
//!     `the_nvme_report_of_a_file_follows_the_driver_of_its_disk`.
//!   - A path longer than `MAX_PATH`, on Windows:
//!     `a_file_at_a_path_longer_than_max_path_opens_writes_and_reads_back`.
//! - TCP
//!   - Bind and listen with socket options, and the options:
//!     `each_socket_option_reads_back_the_value_that_was_set`.
//!   - The peer and local addresses of a stream: `a_stream_gives_the_addresses_that_its_peer_sees`.
//!   - A close that resets: `a_close_with_the_reset_mode_gives_the_peer_a_reset_after_its_bytes`.
//!   - The ordered send queue: `the_send_queue_sends_each_admitted_region_once_in_order_with_no_call`,
//!     `a_full_send_queue_refuses_with_the_region_and_keeps_the_order_of_the_calls`,
//!     `a_close_with_queued_regions_ends_and_gives_back_each_region_once`,
//!     `a_teardown_with_queued_regions_ends_and_gives_back_each_region_once`, and
//!     `a_send_error_of_the_queue_keeps_its_prefix_and_fails_the_write_direction`.
//!   - The file ranges of the send queue, on Linux and macOS:
//!     `a_teardown_with_queued_file_ranges_ends_and_lets_go_of_the_file`, the cases of both surfaces
//!     (`movable::tests::surfaces`), and `range::tests`.
//!   - Accept, connect, receive, send, and close (`law`): the cases of their abandoned and failed
//!     forms.
//!   - Vectored send (`law`): `a_vectored_send_gives_its_exact_progress_across_regions`.
//!   - Receive into a selected buffer:
//!     `a_selected_buffer_is_decrypted_in_place_and_returns_to_its_ring_when_its_last_view_drops_elsewhere`
//!     and `idle_connections_with_a_waiting_selecting_receive_hold_no_receive_buffer`. With no free
//!     slot: `a_selected_receive_with_no_free_slot_takes_a_buffer_from_the_budget`,
//!     `receives_that_wait_for_bytes_share_one_buffer_of_the_budget`, and
//!     `a_stream_that_nobody_reads_stops_no_other_receive`. Also with no room in the budget:
//!     `a_selected_receive_with_no_free_buffer_waits_until_a_buffer_returns`,
//!     `a_returned_buffer_goes_to_the_receive_that_has_bytes`,
//!     `a_receive_into_a_caller_buffer_waits_for_no_buffer_of_the_pool`, and
//!     `a_cancel_and_a_close_end_the_wait_of_a_selected_receive_for_a_buffer`. The slots in use:
//!     `receives_use_only_about_as_many_slots_as_arrive_at_one_time`.
//!   - Half-close: `a_half_close_ends_the_peer_receive_at_the_sent_count_and_local_receives_go_on`
//!     and `a_half_close_on_a_failed_write_direction_sends_no_end_of_stream`.
//!   - Zero-copy sends and their release notices have the ownership cases above.
//!   - A listener group for each worker, in `local::tests`:
//!     `a_tcp_group_of_four_workers_accepts_connections_on_each_worker`.
//! - The timed wait of a loop that owns the driver:
//!   `a_timed_wait_with_no_work_ends_at_its_deadline_on_its_clock`,
//!   `a_timed_wait_whose_deadline_passed_does_not_block`,
//!   `a_completion_ends_a_timed_wait_before_its_deadline`,
//!   `a_wake_ends_a_timed_wait_before_its_deadline`, and, on Linux and macOS,
//!   `signals_do_not_delay_the_deadline_of_a_timed_wait`.
//! - IPC stream
//!   - Bind with mode 0600: `the_socket_file_of_an_ipc_listener_has_mode_0600_when_its_bind_ends`.
//!   - Bind on an existing path:
//!     `a_bind_refuses_a_live_listener_path_and_replaces_only_a_stale_socket_file` and
//!     `a_path_with_no_room_in_a_socket_address_gives_invalid_filename`.
//!   - Accept, connect, receive, send, vectored send, half-close, and close (`law`):
//!     `a_numbered_stream_crosses_an_ipc_stream_with_no_gap_through_the_abandoned_operations`.
//!   - The identity of the peer:
//!     `an_accepted_stream_reports_the_user_group_and_process_of_this_process`.
//! - UDP
//!   - Bind with options, and whole datagrams with their metadata:
//!     `send_metadata_sets_the_source_and_ecn_that_the_receive_metadata_reports`.
//!   - The zone of a link-local local address, on receive and on send:
//!     `a_link_local_destination_keeps_the_index_of_its_interface`.
//!   - Segmented send and coalesced receive:
//!     `a_segmented_send_arrives_as_its_datagrams_and_a_coalesced_receive_reports_its_segment_size`.
//!   - Truncation: `an_oversized_datagram_gives_the_truncation_outcome`.
//!   - Receive into a selected buffer:
//!     `a_selected_datagram_arrives_in_the_slot_of_the_pool_which_returns_at_its_drop`.
//!   - Batches: `a_refused_datagram_ends_its_batch_and_the_report_counts_the_datagrams_before_it`,
//!     `a_batch_receive_returns_several_datagrams_each_with_its_metadata`, and
//!     `a_batch_receive_with_no_free_buffer_waits_until_a_buffer_returns`.
//!   - Half-close: `a_half_close_of_a_udp_socket_refuses_and_changes_nothing`.
//!   - Close (`law`): `a_dropped_receive_leaves_its_datagram_metadata_and_truncation_to_the_next_receive`.
//! - Pipe
//!   - Receive, send, and close (`law`): the pipe cases.
//!   - Adoption: `an_adopted_nonblocking_read_end_waits_for_data`,
//!     `an_adoption_refuses_a_socket_a_wrong_direction_and_a_full_driver`, and
//!     `a_driver_with_one_resource_slot_takes_a_new_resource_after_each_close`.
//!   - Receive into a selected buffer: `idle_read_ends_with_a_waiting_selecting_receive_hold_no_buffer`.
//!   - Half-close: `a_half_close_of_a_pipe_writer_refuses_and_changes_nothing`.
//!   - A send of more than a pipe holds, which holds no kernel thread (Linux):
//!     `a_send_of_more_than_a_pipe_holds_ends_with_the_count_that_fits_and_holds_no_kernel_worker`.
//!   - The piped streams of a child: `the_caller_writes_the_input_while_both_outputs_drain`, and
//!     their waits, which hold no thread:
//!     `waiting_receives_of_256_children_hold_no_kernel_worker_and_each_output_arrives_in_order` (Linux)
//!     and `a_cancel_ends_a_waiting_pipe_receive_at_once_and_the_next_receive_gets_the_later_bytes`.
//! - Readiness of a descriptor of the caller:
//!   `the_waits_for_the_two_directions_of_a_socket_end_each_at_its_own_event` and
//!   `a_wait_after_a_dropped_wait_ends_at_the_data`.
//! - Child process
//!   - Spawn and wait:
//!     `a_child_exit_status_is_reported_once_with_no_sigchld_handler_and_no_helper_thread` and
//!     `a_full_child_table_and_a_full_blocking_service_give_the_command_back`.
//!   - Adoption: `the_driver_never_reaps_a_child_that_the_test_starts_itself`, and on Linux, of a
//!     process descriptor: `a_child_that_clone3_starts_reports_its_exit_once_through_its_adopted_descriptor`,
//!     `a_child_that_clone3_starts_in_a_new_control_group_reports_its_exit_once` (root), and
//!     `a_descriptor_of_no_unreaped_child_is_refused_and_given_back`.
//!   - An exit before the registration, and a lost status:
//!     `a_child_that_ends_before_its_registration_has_its_exit_reported_once` and
//!     `an_ignored_sigchld_ends_the_wait_with_echild`.
//!   - A status that a tracer holds, on Linux:
//!     `a_child_whose_status_a_tracer_holds_does_not_make_the_driver_spin` and
//!     `a_teardown_reaps_a_killed_child_whose_status_comes_late`.
//!   - Signal and kill: `a_kill_ends_the_child_and_a_signal_after_the_reap_refuses`, and through an
//!     adopted descriptor:
//!     `a_signal_and_a_kill_through_an_adopted_descriptor_reach_the_child_and_a_kill_after_the_reap_refuses`.
//!   - Process tree: `a_tree_kill_ends_a_grandchild_and_a_tree_signal_after_the_reap_refuses`, and
//!     a tree that the caller made:
//!     `a_tree_that_the_caller_made_ends_with_its_grandchild_and_a_child_with_no_group_is_refused`.
//!   - End policy: `the_kill_policy_close_kills_and_reaps_the_child`,
//!     `a_teardown_kills_and_reaps_a_child_of_the_kill_policy`, and
//!     `the_keep_policy_leaves_a_closed_and_a_dropped_child_running_and_teardown_counts_them`
//!     (`law`).
//! - Signal
//!   - A stream of a signal: `several_raises_before_one_poll_give_one_report` and
//!     `two_streams_of_one_signal_on_two_drivers_both_report`.
//!   - Close: `a_close_restores_the_earlier_disposition_and_other_signals_keep_theirs`.
//!   - Refusals: `a_fault_an_uncatchable_or_a_reserved_signal_and_a_full_registry_refuse`.
//!   - Escalation: `escalation_at_the_second_delivery_ends_a_child_that_never_polls`.

use core::num::NonZeroU64;

use super::{Config, Delivery, Driver};
use crate::blocking::{self, Service};
use crate::capacity::Budget;

/// Where the completions of a case come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Backend {
    /// The io_uring ring, as the kernel posts them.
    #[cfg(linux_kernel)]
    Kernel,
    /// The backend of the target under `Delivery::Controlled`: each completion comes at the turn
    /// after the one that took it, unless the case holds, fails, or repeats it. On Windows, no
    /// socket skips its packet.
    Controlled,
    /// The epoll poller, as its nonblocking calls end. Each file operation runs on a blocking
    /// service of the case.
    #[cfg(linux_kernel)]
    Epoll,
    /// The io_uring ring with its file table (`Files::Registered`). Sockets, pipes and local file
    /// operations use the table. A kernel that keeps the file of an emptied place open
    /// gives the ring no table, so the cases there check that the setting keeps each contract.
    #[cfg(linux_kernel)]
    Registered,
    /// The io_uring ring with one submission for each receive of a stream (`Shot::Single`). The
    /// default is one multishot receive for each stream, which `Kernel` runs.
    #[cfg(linux_kernel)]
    Single,
    /// The completion port, where each socket that passes the installed-provider check skips the
    /// packet of a call that ends at once: the return of that call is its terminal event. Each file
    /// operation with no overlapped form runs on a blocking service of the case.
    #[cfg(target_os = "windows")]
    Iocp,
    /// The completion port with the I/O ring of the files: each read, write, and sync of a file is
    /// an entry of the ring, and each other file operation runs on a blocking service of the case.
    #[cfg(target_os = "windows")]
    IoRing,
    /// The kqueue poller, as its nonblocking calls end. Each file operation runs on a blocking
    /// service of the case.
    #[cfg(target_vendor = "apple")]
    Kqueue,
}

/// A driver of `config` that takes its completions from `backend`.
#[cfg(target_vendor = "apple")]
pub(super) fn driver(config: Config, backend: Backend) -> Driver {
    let config = match backend {
        Backend::Kqueue => config,
        Backend::Controlled => config.delivery(Delivery::Controlled),
    };
    let mut driver = super::tests::driver(config.backend(super::Backend::Kqueue));
    driver.use_blocking(service().submitter());
    driver
}

/// A driver of `config` that takes its completions from `backend`.
#[cfg(target_os = "windows")]
pub(super) fn driver(config: Config, backend: Backend) -> Driver {
    let (selected, config) = match backend {
        Backend::IoRing => (super::Backend::IoRing, config),
        Backend::Iocp => (super::Backend::Iocp, config),
        Backend::Controlled => (super::Backend::Iocp, config.delivery(Delivery::Controlled)),
    };
    let mut driver = super::tests::driver(config.backend(selected));
    driver.use_blocking(service().submitter());
    driver
}

/// A driver of `config` that takes its completions from `backend`.
#[cfg(linux_kernel)]
pub(super) fn driver(config: Config, backend: Backend) -> Driver {
    let (selected, config) = match backend {
        Backend::Kernel => (super::Backend::IoUring, config),
        Backend::Controlled => (super::Backend::IoUring, config.delivery(Delivery::Controlled)),
        Backend::Epoll => (super::Backend::Epoll, config),
        Backend::Registered => (super::Backend::IoUring, config.files(super::Files::Registered)),
        Backend::Single => (super::Backend::IoUring, config.receives(super::Shot::Single)),
    };
    let mut driver = super::tests::driver(config.backend(selected));
    if backend == Backend::Registered {
        assert_eq!(driver.report().files(), super::tests::registered_files());
        let budget = Budget::new(NonZeroU64::new(1 << 20).unwrap());
        let slot = core::alloc::Layout::new::<[u8; 4096]>();
        drop(driver.file_pool(&budget, core::num::NonZeroU32::MIN, slot).unwrap());
        // The drop woke the driver, which now unpins the pool. No wait of a case then ends early.
        driver.wait().unwrap();
        driver.turn().unwrap();
    }
    if backend == Backend::Single {
        assert_eq!(driver.report().receives(), super::Shot::Single);
    }
    if backend == Backend::Epoll {
        driver.use_blocking(service().submitter());
    }
    driver
}

/// A blocking service for the file operations of an epoll, a kqueue, or an IOCP driver. It lives
/// until the test process ends, as the threads of the case do.
fn service() -> &'static Service {
    let budget = Budget::new(NonZeroU64::new(64 << 20).unwrap());
    let config = blocking::Config::new().threads(4).jobs(64).stack(256 << 10);
    alloc::boxed::Box::leak(alloc::boxed::Box::new(Service::new(&budget, config).unwrap()))
}

/// Gives each case a test on each backend of the target, and under controlled delivery: on Linux,
/// the kernel, the kernel with its file table, and epoll; on macOS, kqueue; on Windows, the port. Each case of the `files` block also
/// has a test on IoRing on Windows, which differs from IOCP only in its files. A
/// case with a `cfg` runs only where it holds, for example a case of pipes only on Linux.
macro_rules! cases {
    (
        files { $($(#[$fmeta:meta])* $($fmodule:ident)::+ => $fcase:ident),* $(,)? }
        $($(#[$meta:meta])* $($module:ident)::+ => $case:ident),* $(,)?
    ) => {
        cases! {
            @all
            [$($(#[$fmeta])* $($fmodule)::+ => $fcase,)*]
            [$($(#[$meta])* $($module)::+ => $case,)*]
        }
    };
    (@linux $($cases:tt)*) => {
        cases!(@backend io_uring, linux_kernel, Kernel; $($cases)*);
        cases!(@backend epoll, linux_kernel, Epoll; $($cases)*);
    };
    (@all [$($files:tt)*] [$($others:tt)*]) => {
        cases!(@backend kernel, linux_kernel, Kernel; $($files)* $($others)*);
        cases!(@backend controlled, all(), Controlled; $($files)* $($others)*);
        cases!(@backend epoll, linux_kernel, Epoll; $($files)* $($others)*);
        cases!(@backend registered, linux_kernel, Registered; $($files)* $($others)*);
        cases!(@backend single, linux_kernel, Single; $($files)* $($others)*);
        cases!(@backend iocp, target_os = "windows", Iocp; $($files)* $($others)*);
        cases!(@backend io_ring, target_os = "windows", IoRing; $($files)*);
        cases!(@backend kqueue, target_vendor = "apple", Kqueue; $($files)* $($others)*);
    };
    (@backend $name:ident, $cfg:meta, $backend:ident; $($(#[$meta:meta])* $($module:ident)::+ => $case:ident,)*) => {
        #[cfg($cfg)]
        mod $name {
            $(
                $(#[$meta])*
                #[test]
                fn $case() {
                    crate::driver::$($module::)+$case(crate::driver::suite::Backend::$backend);
                }
            )*
        }
    };
}

/// Gives each case one test, with no backend parameter.
macro_rules! once {
    ($($(#[$meta:meta])* $($module:ident)::+ => $case:ident),* $(,)?) => {
        mod once {
            $(
                $(#[$meta])*
                #[test]
                fn $case() {
                    crate::driver::$($module::)+$case();
                }
            )*
        }
    };
}

/// The ownership law.
mod law {
    #[cfg(target_os = "windows")]
    mod rio;

    mod zero_copy {
        cases! {
            @linux
            tests => zero_copy_udp_releases_each_lease_at_its_notice_and_close_waits_for_the_last,
            tests => a_udp_close_reports_a_late_release_without_reusing_its_buffer,
            tests => zero_copy_udp_cancellation_before_submission_needs_no_notice,
            tests => zero_copy_stream_sends_keep_their_order_and_each_release_gives_its_lease_at_its_notice,
            tests => zero_copy_stream_cancellation_before_submission_gives_the_lease_back,
            tests => a_dropped_partial_zero_copy_send_fails_the_write_direction_with_its_count,
            tests => a_vectored_zero_copy_send_goes_in_order_and_its_release_gives_the_regions,
            tests => a_close_with_pending_notices_returns_and_the_peer_reads_each_byte_then_the_end,
            tests => the_drain_limit_resets_a_detached_stream_and_its_notices_release_the_leases,
            tests => teardown_resets_each_stream_that_waits_for_a_release_notice,
            tests => a_budget_refusal_resets_detached_streams_oldest_first_until_their_payloads_hold_the_charge,
            tests => a_release_before_the_drain_limit_gives_a_detached_stream_a_new_limit,
            tests => pressure_resets_the_oldest_stream_after_its_deadline_renews,
            tests => the_send_queue_sends_a_large_region_with_a_zero_copy_send_and_drops_it_at_its_release,
            tests => a_gathered_send_keeps_each_lease_until_release_and_copies_on_budget_refusal,
            tests => the_send_queue_sends_the_rest_of_a_large_region_that_went_in_part,
            tests => the_send_queue_uses_no_zero_copy_send_while_half_of_the_operation_slots_are_in_use,
            tests => the_send_queue_of_a_stream_to_a_loopback_address_uses_no_zero_copy_send,
            #[cfg(movable_io)]
            tests::lent => a_movable_queue_drops_a_large_region_at_its_release_and_not_at_its_send_result,
            #[cfg(movable_io)]
            tests::lent => a_movable_close_at_another_home_leaves_the_peer_each_byte_that_the_kernel_took,
            #[cfg(movable_io)]
            tests::lent => a_send_queue_copies_a_region_whose_zero_copy_send_the_kernel_refuses,
        }
    }

    cases! {
        files {
            // Short I/O.
            file::tests => a_short_read_gives_its_exact_extent_and_the_exact_read_reports_incomplete_progress,
            // Completions that come together: each one ends its operation.
            file::tests => two_reads_started_in_one_turn_each_end_with_their_bytes,
            // An abandoned file write.
            file::tests => a_dropped_write_changes_the_file_and_keeps_its_lease_until_its_completion,
            // The group commit of the syncs of a file.
            file::tests => a_sync_that_starts_during_a_flush_waits_for_the_next_one,
            file::tests => syncs_that_start_together_each_end,
            #[cfg(target_os = "windows")]
            file::tests => a_dropped_write_that_returns_pending_keeps_its_lease_until_its_packet,
        }
        // Short I/O.
        tests => a_dropped_partial_send_fails_the_write_direction_and_reports_its_count_once,
        tests => a_send_of_each_byte_sends_each_byte_also_after_its_drop,
        #[cfg(unix)]
        tests => a_send_of_each_byte_that_a_reset_ends_gives_the_count_of_the_bytes_that_went,
        tests => a_vectored_send_gives_its_exact_progress_across_regions,
        // Failed I/O.
        tests => a_connect_to_a_port_with_no_listener_is_refused,
        tests => a_dropped_receive_that_failed_leaves_its_error_to_the_next_receive,
        #[cfg(unix)]
        pipe::tests => a_send_after_the_reader_closed_gives_broken_pipe,
        // The return of a writable region, with its exact extent, at its own address.
        tests => a_request_into_an_owned_buffer_and_a_response_from_a_lease_keep_their_addresses,
        // Forgotten futures.
        #[cfg(unix)]
        tests => a_forgotten_future_releases_its_buffer_only_after_the_terminal_completion,
        tests => a_forgotten_receive_leaves_its_bytes_to_the_next_receive_which_gives_them_before_it_submits,
        // Abandoned operations: a stream receive and send, a datagram receive, a spawn, and a child
        // wait.
        tests => a_dropped_receive_leaves_its_bytes_to_the_next_receives_in_order,
        // A receive that stops before the last byte in the socket.
        #[cfg(unix)]
        tests => the_bytes_after_urgent_data_come_with_no_later_event,
        #[cfg(linux_kernel)]
        ipc::tests => the_bytes_after_a_passed_descriptor_come_with_no_later_event,
        tests => a_dropped_send_that_sends_all_its_bytes_reports_nothing_and_the_next_send_succeeds,
        tests => a_dropped_partial_vectored_send_fails_the_write_direction_with_its_count,
        tests => two_dropped_sends_and_a_third_send_run_in_start_order,
        // One acceptor gives a connection to another driver.
        #[cfg(unix)]
        tests => a_stream_that_one_driver_releases_runs_on_the_driver_that_adopts_it,
        // A send that waits in the driver at close and at teardown.
        #[cfg(linux_kernel)]
        tests => close_ends_a_waiting_send_unsent_and_releases_its_lease_once,
        #[cfg(linux_kernel)]
        tests => teardown_ends_a_waiting_send_unsent_and_releases_its_lease_once,
        #[cfg(unix)]
        pipe::tests => a_numbered_stream_crosses_a_pipe_with_no_gap_and_ends_at_the_close_of_the_writer,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_numbered_stream_crosses_an_ipc_stream_with_no_gap_through_the_abandoned_operations,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_numbered_stream_crosses_a_named_pipe_with_no_gap_through_the_abandoned_operations,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_cancel_of_a_named_pipe_write_in_the_kernel_gives_its_exact_count,
        tests => a_dropped_receive_leaves_its_datagram_metadata_and_truncation_to_the_next_receive,
        #[cfg(unix)]
        process::tests => a_dropped_spawn_ends_at_the_return_of_its_job_and_its_child_ends_by_its_policy,
        #[cfg(unix)]
        process::tests => a_dropped_wait_and_child_leave_no_zombie_after_the_exit,
        // An abandoned accept.
        tests => a_dropped_accept_leaves_its_connection_to_the_next_accept,
        tests => a_full_driver_keeps_the_connection_for_the_accept_after_a_close,
        tests => a_full_driver_refuses_a_new_resource_and_names_the_setting,
        // A late completion: it comes after the end of the interest in it.
        #[cfg(unix)]
        tests => a_dropped_connect_that_completes_closes_its_connection,
        // Cancel while running.
        tests => an_explicit_cancel_of_a_receive_gives_its_buffer_and_bytes_with_no_copy,
        tests => an_explicit_cancel_of_a_send_gives_its_progress_and_keeps_the_direction_usable,
        // Close while a peer refuses to read.
        tests => close_cancels_each_dropped_operation_by_its_own_request_and_reports_the_send,
        // The cancel of a send that runs, and the ownership after `CancelIoEx`, on Windows.
        #[cfg(target_os = "windows")]
        tests => an_explicit_cancel_of_a_send_in_the_kernel_waits_for_its_packet_and_a_close_aborts_it,
        #[cfg(target_os = "windows")]
        tests => a_cancelled_receive_keeps_its_buffer_until_its_packet,
        #[cfg(unix)]
        pipe::tests => a_close_returns_while_the_other_end_is_idle_and_reports_the_cancelled_send,
        // Close and teardown with no live debt.
        tests => close_releases_the_bytes_and_the_connection_that_no_operation_took,
        #[cfg(unix)]
        tests => teardown_cancels_a_read_with_no_data_closes_its_pipe_and_reports_it,
        #[cfg(unix)]
        tests => a_dropped_driver_ends_its_futures_and_keeps_the_buffers_of_running_operations,
        #[cfg(unix)]
        process::tests => the_keep_policy_leaves_a_closed_and_a_dropped_child_running_and_teardown_counts_them,
    }

    // The refused submissions, also of a resource or a child that another driver made.
    once! {
        #[cfg(unix)]
        tests => a_full_driver_refuses_a_submission_and_returns_its_resources,
        tests => a_batch_larger_than_the_submission_queue_refuses_and_gives_its_datagrams_back,
        tests => a_resource_of_another_driver_refuses_and_each_driver_keeps_its_own,
        #[cfg(unix)]
        process::tests => a_child_of_another_driver_refuses_and_no_child_gets_the_kill,
    }

    /// The cases that a kernel cannot make on demand.
    #[cfg(unix)]
    mod controlled_only {
        use alloc::vec::Vec;
        use core::future::Future;
        use core::pin::Pin;
        use core::task::{Context, Waker};
        use std::io::Write as _;
        use std::os::fd::OwnedFd;

        use crate::buffer::{Backing, Buffer as _};
        use crate::driver::Config;
        use crate::driver::suite::{Backend, driver};
        use crate::driver::tests::{drive, held, hold};

        /// Whether one poll of `future` leaves it pending.
        fn pending<F: Future + Unpin>(future: &mut F) -> bool {
            Pin::new(future)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        }

        /// A late completion with the identity of an ended receive, whose slot a later receive
        /// holds now, changes nothing, because its generation is stale. The later receive gives its
        /// own result.
        #[test]
        fn a_stale_completion_after_the_slot_is_used_again_changes_nothing() {
            let mut driver = driver(Config::new().operations(1), Backend::Controlled);
            let (read, mut write) = std::io::pipe().expect("the test host makes a pipe");
            let mut reader = driver.adopt_reader(OwnedFd::from(read)).expect("the driver has room");
            let first = driver
                .recv(&mut reader, Backing::from(Vec::with_capacity(8)))
                .expect("the driver has room");
            let old = first.id();
            write.write_all(b"a").expect("the pipe has room");
            assert_eq!(drive(&mut driver, first).expect("the driver runs").1.bytes(), b"a");

            // The one operation slot takes the next receive, with a new generation.
            let mut second = driver
                .recv(&mut reader, Backing::from(Vec::with_capacity(8)))
                .expect("the driver has room");
            let new = second.id();
            assert_eq!(new.op.index(), old.op.index());
            assert_ne!(new.op.generation(), old.op.generation());
            let mut control = driver.control().unwrap();
            control.hold(new).unwrap();
            assert_eq!(control.deliver(old), Err(crate::driver::ControlError::Ended));
            driver
                .control()
                .expect("the driver is controlled")
                .repeat(old)
                .expect("the first receive got its completion");
            while driver.turn().expect("a turn works").more() {}
            assert!(pending(&mut second), "the stale completion ended the receive");

            write.write_all(b"b").expect("the pipe has room");
            assert_eq!(held(&mut driver, new).unwrap(), 1);
            driver.turn().unwrap();
            assert!(pending(&mut second), "the old identity cleared the new hold");
            driver.control().unwrap().deliver(new).unwrap();
            assert_eq!(drive(&mut driver, second).expect("the driver runs").1.bytes(), b"b");
        }

        /// A cancel whose result says that its receive already runs ends nothing: the receive
        /// ends at its own completion, which comes later, and gives its own buffer with its bytes,
        /// with no copy.
        #[test]
        fn a_cancel_that_finds_its_receive_running_waits_for_the_completion_of_the_receive() {
            let mut driver = driver(Config::new(), Backend::Controlled);
            let (read, mut write) = std::io::pipe().expect("the test host makes a pipe");
            let mut reader = driver.adopt_reader(OwnedFd::from(read)).expect("the driver has room");
            let buffer = Backing::from(Vec::with_capacity(64));
            let address = buffer.as_ptr();
            let mut receive = driver.recv(&mut reader, buffer).expect("the driver has room");
            let id = hold(&mut driver, &receive);
            write.write_all(b"hello").expect("the pipe has room");
            assert_eq!(held(&mut driver, id).expect("the receive works"), 5);

            // The completion waits, and the result of the cancel says that the receive already
            // runs.
            let mut control = driver.control().expect("the driver is controlled");
            control.cancel_finds_running(id).expect("the receive is of the driver");
            receive.cancel();
            while driver.turn().expect("a turn works").more() {}
            assert!(pending(&mut receive), "the result of the cancel ended the receive");

            driver
                .control()
                .expect("the driver is controlled")
                .deliver(id)
                .expect("the receive is of the driver");
            let (count, buffer) = drive(&mut driver, receive).expect("the driver runs");
            let count = count.expect("the receive works");
            assert_eq!((count, buffer.as_ptr(), buffer.bytes()), (5, address, &b"hello"[..]));
            assert_eq!(driver.copied(), 0);
        }
    }
}

/// The operations of the initial surface.
mod operation {
    cases! {
        files {
            file::tests => a_misaligned_direct_io_buffer_refuses_before_submission,
            file::tests => vectored_writes_and_reads_keep_the_order_of_their_regions,
            file::tests => a_vectored_write_and_read_of_many_regions_make_progress,
            file::tests => a_length_change_runs_on_the_ring_from_linux_6_9_and_on_the_blocking_service_before,
            file::tests => a_preallocation_keeps_or_extends_the_length_and_allocates_its_blocks,
            file::tests => a_punched_hole_reads_as_zeros_keeps_the_length_and_frees_its_blocks,
            file::tests => an_unaligned_hole_reads_as_zeros_and_the_bytes_around_it_stay,
            file::tests => a_write_after_the_end_of_an_extending_allocation_keeps_each_byte,
            file::tests => a_rename_an_unlink_and_a_directory_sync_complete,
            #[cfg(unix)]
            file::tests => an_open_and_a_rename_in_a_held_directory_follow_the_directory_not_its_path,
            file::tests => a_directory_with_read_access_only_opens_and_its_sync_gives_the_result_of_its_system,
            file::tests => a_file_of_another_driver_refuses_before_each_other_check,
            #[cfg(target_os = "windows")]
            file::tests => the_nvme_report_of_a_file_follows_the_driver_of_its_disk,
            #[cfg(target_os = "windows")]
            file::tests => a_file_at_a_path_longer_than_max_path_opens_writes_and_reads_back,
        }
        // TCP.
        tests => each_socket_option_reads_back_the_value_that_was_set,
        tests => a_stream_gives_the_addresses_that_its_peer_sees,
        tests => a_close_with_the_reset_mode_gives_the_peer_a_reset_after_its_bytes,
        tests => the_send_queue_sends_each_admitted_region_once_in_order_with_no_call,
        tests => a_full_send_queue_refuses_with_the_region_and_keeps_the_order_of_the_calls,
        tests => a_close_with_queued_regions_ends_and_gives_back_each_region_once,
        tests => a_teardown_with_queued_regions_ends_and_gives_back_each_region_once,
        #[cfg(unix)]
        range::tests => a_teardown_with_queued_file_ranges_ends_and_lets_go_of_the_file,
        tests => a_send_error_of_the_queue_keeps_its_prefix_and_fails_the_write_direction,
        tests => a_selected_receive_with_no_free_slot_takes_a_buffer_from_the_budget,
        tests => receives_that_wait_for_bytes_share_one_buffer_of_the_budget,
        tests => a_stream_that_nobody_reads_stops_no_other_receive,
        tests => a_selected_receive_with_no_free_buffer_waits_until_a_buffer_returns,
        tests => a_returned_buffer_goes_to_the_receive_that_has_bytes,
        tests => a_receive_into_a_caller_buffer_waits_for_no_buffer_of_the_pool,
        tests => a_batch_receive_with_no_free_buffer_waits_until_a_buffer_returns,
        tests => receives_use_only_about_as_many_slots_as_arrive_at_one_time,
        tests => a_cancel_and_a_close_end_the_wait_of_a_selected_receive_for_a_buffer,
        tests => a_connected_stream_waits_for_late_bytes_and_for_room_to_send,
        tests => a_selected_buffer_is_decrypted_in_place_and_returns_to_its_ring_when_its_last_view_drops_elsewhere,
        tests => idle_connections_with_a_waiting_selecting_receive_hold_no_receive_buffer,
        tests => a_half_close_ends_the_peer_receive_at_the_sent_count_and_local_receives_go_on,
        tests => a_half_close_on_a_failed_write_direction_sends_no_end_of_stream,
        // The timed wait of a loop that owns the driver.
        tests => a_timed_wait_with_no_work_ends_at_its_deadline_on_its_clock,
        tests => a_timed_wait_whose_deadline_passed_does_not_block,
        tests => a_completion_ends_a_timed_wait_before_its_deadline,
        tests => a_wake_ends_a_timed_wait_before_its_deadline,
        #[cfg(unix)]
        tests => signals_do_not_delay_the_deadline_of_a_timed_wait,
        // IPC stream.
        #[cfg(target_os = "windows")]
        ipc::windows::tests => an_accepted_stream_reports_the_process_and_user_of_its_client,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_bind_refuses_a_pipe_name_with_an_instance_also_one_that_a_squatter_made_first,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_remote_client_of_a_pipe_is_rejected,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_waiting_accept_ends_at_the_close_of_its_listener_and_the_name_binds_again,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_path_that_is_not_a_pipe_name_gives_invalid_input_and_a_long_name_invalid_filename,
        #[cfg(target_os = "windows")]
        ipc::windows::tests => a_burst_of_backlog_clients_connects_and_each_one_is_accepted,
        #[cfg(target_os = "windows")]
        #[ignore = "needs a second OS user with a password, which the Windows run makes"]
        ipc::windows::tests => a_connect_of_a_second_os_user_is_denied,
        #[cfg(target_os = "windows")]
        #[ignore = "needs a second OS user with a password, which the Windows run makes"]
        ipc::windows::tests => a_client_reads_the_process_and_user_of_a_server_of_a_second_os_user,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => the_socket_file_of_an_ipc_listener_has_mode_0600_when_its_bind_ends,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_bind_refuses_a_live_listener_path_and_replaces_only_a_stale_socket_file,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_bind_refuses_while_a_listener_holds_the_lock_of_its_path,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_bind_does_not_replace_the_socket_file_of_a_live_listener_with_no_lock,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_connect_to_a_full_listener_is_busy_and_to_a_closed_one_is_refused,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_bind_does_not_replace_the_socket_file_of_a_busy_listener_that_holds_the_lock,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => a_path_with_no_room_in_a_socket_address_gives_invalid_filename,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => an_accepted_stream_reports_the_user_group_and_process_of_this_process,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        ipc::tests => an_accepted_stream_of_a_closed_peer_reports_its_user_and_group,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        #[ignore = "starts a process as a second OS user, which only root can do"]
        ipc::tests => a_connect_of_a_second_os_user_is_refused,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        #[ignore = "starts a process as a second OS user, which only root can do"]
        ipc::tests => an_accepted_stream_reports_the_user_group_and_process_of_its_peer,
        #[cfg(any(linux_kernel, target_vendor = "apple"))]
        #[ignore = "changes the owner of a file to a second OS user, which only root can do"]
        ipc::tests => a_bind_does_not_replace_a_stale_socket_file_of_another_user,
        // UDP.
        tests => send_metadata_sets_the_source_and_ecn_that_the_receive_metadata_reports,
        #[cfg_attr(
            not(target_vendor = "apple"),
            ignore = "needs `fe80::1` on the loopback interface, which only an administrator can add"
        )]
        tests => a_link_local_destination_keeps_the_index_of_its_interface,
        #[cfg(not(target_vendor = "apple"))]
        tests => a_segmented_send_arrives_as_its_datagrams_and_a_coalesced_receive_reports_its_segment_size,
        #[cfg(target_vendor = "apple")]
        tests => a_segment_size_gives_no_segmentation_and_a_batch_sends_only_the_datagrams_before_it,
        tests => an_oversized_datagram_gives_the_truncation_outcome,
        tests => a_selected_datagram_arrives_in_the_slot_of_the_pool_which_returns_at_its_drop,
        tests => a_refused_datagram_ends_its_batch_and_the_report_counts_the_datagrams_before_it,
        tests => a_batch_receive_returns_several_datagrams_each_with_its_metadata,
        tests => a_half_close_of_a_udp_socket_refuses_and_changes_nothing,
        // Pipe.
        #[cfg(unix)]
        pipe::tests => an_adopted_nonblocking_read_end_waits_for_data,
        #[cfg(unix)]
        pipe::tests => a_driver_with_one_resource_slot_takes_a_new_resource_after_each_close,
        #[cfg(unix)]
        pipe::tests => idle_read_ends_with_a_waiting_selecting_receive_hold_no_buffer,
        #[cfg(unix)]
        pipe::tests => a_half_close_of_a_pipe_writer_refuses_and_changes_nothing,
        #[cfg(linux_kernel)]
        pipe::tests => a_send_of_more_than_a_pipe_holds_ends_with_the_count_that_fits_and_holds_no_kernel_worker,
        // Readiness of a descriptor of the caller.
        #[cfg(unix)]
        readiness::tests => the_waits_for_the_two_directions_of_a_socket_end_each_at_its_own_event,
        #[cfg(unix)]
        readiness::tests => a_wait_after_a_dropped_wait_ends_at_the_data,
        // Child process.
        #[cfg(unix)]
        process::tests => a_child_exit_status_is_reported_once_with_no_sigchld_handler_and_no_helper_thread,
        #[cfg(unix)]
        process::tests => a_full_child_table_and_a_full_blocking_service_give_the_command_back,
        #[cfg(unix)]
        process::tests => one_turn_collects_both_spawn_replies_after_the_worker_wakes_it,
        #[cfg(unix)]
        process::tests => the_driver_never_reaps_a_child_that_the_test_starts_itself,
        #[cfg(unix)]
        process::tests => a_kill_ends_the_child_and_a_signal_after_the_reap_refuses,
        #[cfg(unix)]
        process::tests => a_tree_kill_ends_a_grandchild_and_a_tree_signal_after_the_reap_refuses,
        #[cfg(unix)]
        process::tests => a_tree_that_the_caller_made_ends_with_its_grandchild_and_a_child_with_no_group_is_refused,
        #[cfg(linux_kernel)]
        process::tests => a_child_that_clone3_starts_reports_its_exit_once_through_its_adopted_descriptor,
        #[cfg(linux_kernel)]
        process::tests => a_signal_and_a_kill_through_an_adopted_descriptor_reach_the_child_and_a_kill_after_the_reap_refuses,
        #[cfg(linux_kernel)]
        #[ignore = "makes a control group, which needs root and a writable cgroup2 file system"]
        process::tests => a_child_that_clone3_starts_in_a_new_control_group_reports_its_exit_once,
        #[cfg(unix)]
        process::tests => the_caller_writes_the_input_while_both_outputs_drain,
        #[cfg(unix)]
        process::tests => a_cancel_ends_a_waiting_pipe_receive_at_once_and_the_next_receive_gets_the_later_bytes,
        #[cfg(linux_kernel)]
        process::tests => waiting_receives_of_256_children_hold_no_kernel_worker_and_each_output_arrives_in_order,
        #[cfg(unix)]
        process::tests => the_kill_policy_close_kills_and_reaps_the_child,
        #[cfg(unix)]
        process::tests => a_teardown_kills_and_reaps_a_child_of_the_kill_policy,
        #[cfg(linux_kernel)]
        process::tests => a_teardown_reaps_a_killed_child_whose_status_comes_late,
        #[cfg(unix)]
        process::tests => a_child_that_ends_before_its_registration_has_its_exit_reported_once,
        #[cfg(unix)]
        process::tests => an_ignored_sigchld_ends_the_wait_with_echild,
        #[cfg(linux_kernel)]
        process::tests => a_child_whose_status_a_tracer_holds_does_not_make_the_driver_spin,
        // Signal: the delivery to the wake of the home of each backend.
        #[cfg(unix)]
        signal::tests => several_raises_before_one_poll_give_one_report,
        #[cfg(unix)]
        signal::tests => two_streams_of_one_signal_on_two_drivers_both_report,
    }

    // A refused adoption, and the registrations of signal streams, which use no backend.
    once! {
        #[cfg(unix)]
        pipe::tests => an_adoption_refuses_a_socket_a_wrong_direction_and_a_full_driver,
        #[cfg(linux_kernel)]
        process::tests => a_descriptor_of_no_unreaped_child_is_refused_and_given_back,
        #[cfg(linux_kernel)]
        tests => a_stream_with_no_place_in_the_file_table_runs_on_its_plain_descriptor,
        #[cfg(unix)]
        signal::tests => a_close_restores_the_earlier_disposition_and_other_signals_keep_theirs,
        #[cfg(unix)]
        signal::tests => a_fault_an_uncatchable_or_a_reserved_signal_and_a_full_registry_refuse,
        #[cfg(unix)]
        signal::tests => escalation_at_the_second_delivery_ends_a_child_that_never_polls,
    }
}

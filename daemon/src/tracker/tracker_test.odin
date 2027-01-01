package tracker

import "core:mem"
import "core:net"
import "core:testing"
import "core:time"

// Callers delete Error.message, so it must never be a literal.
@(test)
error_messages_can_be_freed :: proc(t: ^testing.T) {
	track: mem.Tracking_Allocator
	mem.tracking_allocator_init(&track, context.allocator)
	defer mem.tracking_allocator_destroy(&track)
	track.bad_free_callback = mem.tracking_allocator_bad_free_callback_add_to_array
	alloc := mem.tracking_allocator(&track)

	check :: proc(t: ^testing.T, err: Error, alloc: mem.Allocator) {
		testing.expect(t, err.kind != .None)
		testing.expect(t, err.message != "")
		delete(err.message, alloc)
	}
	for body in ([?]string{"<html>not bencode</html>", "i1e", "d14:failure reason4:busye"}) {
		_, err := parse_announce_body(transmute([]byte)body, alloc)
		check(t, err, alloc)
	}
	_, err := announce("wss://tracker.example", {}, alloc)
	check(t, err, alloc)

	testing.expect_value(t, len(track.bad_free_array), 0)
	testing.expect_value(t, len(track.allocation_map), 0)
}

@(test)
silent_udp_tracker_is_a_timeout :: proc(t: ^testing.T) {
	sock, serr := net.make_bound_udp_socket(net.IP4_Loopback, 0)
	testing.expect(t, serr == nil)
	defer net.close(sock)
	net.set_option(sock, .Receive_Timeout, 100 * time.Millisecond)

	_, _, err := udp_recv_matching(sock, {}, 1, u32(UDP_Action.Connect))
	testing.expect_value(t, err.kind, Error_Kind.Request_Failed)
	testing.expect_value(t, err.message, "UDP tracker timed out")
	delete(err.message)
}

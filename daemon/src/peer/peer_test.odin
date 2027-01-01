package peer

import "core:net"
import "core:sync"
import "core:testing"
import "core:thread"
import "core:time"

@(private = "file")
Accept_Run :: struct {
	listener: net.TCP_Socket,
	kind:     Error_Kind,
	done:     bool,
}

// A connected peer that never completes its handshake must be dropped, whether
// it says nothing or sends a byte now and then to keep each single read alive.
@(private = "file")
expect_dropped :: proc(t: ^testing.T, drip: bool) {
	listener, lerr := net.listen_tcp({net.IP4_Loopback, 0})
	testing.expect(t, lerr == nil)
	defer net.close(listener)
	net.set_blocking(listener, false)
	ep, _ := net.bound_endpoint(listener)
	client, derr := net.dial_tcp(ep)
	testing.expect(t, derr == nil)

	run := Accept_Run{listener = listener}
	th := thread.create_and_start_with_poly_data(&run, proc(run: ^Accept_Run) {
		_, _, err := accept_session(run.listener, {}, timeout = time.Second)
		run.kind = err.kind
		delete(err.message)
		sync.atomic_store(&run.done, true)
	})

	start := time.tick_now()
	for !sync.atomic_load(&run.done) && time.tick_since(start) < HANDSHAKE_TIMEOUT + 3 * time.Second {
		if drip {
			net.send_tcp(client, {0xff})
		}
		time.sleep(200 * time.Millisecond)
	}
	testing.expect(t, sync.atomic_load(&run.done), "accept_session is still waiting")
	net.close(client) // lets a stuck accept_session finish
	thread.join(th)
	thread.destroy(th)
	testing.expect(t, run.kind != .None, "a peer that never shook hands was accepted")
}

@(test)
silent_inbound_peer_is_dropped :: proc(t: ^testing.T) {
	expect_dropped(t, false)
}

@(test)
dripping_inbound_peer_is_dropped :: proc(t: ^testing.T) {
	expect_dropped(t, true)
}

@(test)
offer_wait_ends_on_stop :: proc(t: ^testing.T) {
	offer := peer_offer_make()
	defer peer_offer_destroy(&offer)
	testing.expect(t, !peer_offer_wait_stop(&offer, 10 * time.Millisecond))

	th := thread.create_and_start_with_poly_data(&offer, proc(o: ^Peer_Offer) {
		time.sleep(100 * time.Millisecond)
		peer_offer_stop(o)
	})
	start := time.tick_now()
	testing.expect(t, peer_offer_wait_stop(&offer, 20 * time.Second))
	testing.expect(t, time.tick_since(start) < 5 * time.Second)
	thread.join(th)
	thread.destroy(th)
}

@(test)
quiet_peer_is_a_timeout_not_a_failure :: proc(t: ^testing.T) {
	listener, lerr := net.listen_tcp({net.IP4_Loopback, 0})
	testing.expect(t, lerr == nil)
	defer net.close(listener)
	ep, _ := net.bound_endpoint(listener)
	sock, derr := net.dial_tcp(ep)
	testing.expect(t, derr == nil)
	defer net.close(sock)
	net.set_option(sock, .Receive_Timeout, 100 * time.Millisecond)

	buf: [4]byte
	err := read_all(sock, buf[:])
	testing.expect_value(t, err.kind, Error_Kind.Timeout)
	delete(err.message)

	stream := stream_from_tcp(sock)
	_, err = stream_recv_raw(&stream, buf[:])
	testing.expect_value(t, err.kind, Error_Kind.Timeout)
	delete(err.message)
}

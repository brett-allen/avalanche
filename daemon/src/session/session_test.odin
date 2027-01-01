package session

import "base:runtime"
import "core:fmt"
import "core:mem"
import "core:net"
import "core:os"
import "core:path/filepath"
import "core:sync"
import "core:testing"
import "core:thread"
import "core:time"
import "avalanche:peer"

// Fake_Tracker answers every announce with one peer: itself. That peer accepts
// connections and hangs up, which keeps a torrent in the Downloading state.
@(private = "file")
Fake_Tracker :: struct {
	sock:      net.TCP_Socket,
	port:      int,
	announces: int,
	stop:      bool,
	th:        ^thread.Thread,
}

@(private = "file")
fake_tracker_start :: proc(t: ^testing.T, f: ^Fake_Tracker) {
	err: net.Network_Error
	f.sock, err = net.listen_tcp({net.IP4_Loopback, 0})
	testing.expect(t, err == nil)
	ep, _ := net.bound_endpoint(f.sock)
	f.port = ep.port
	f.th = thread.create_and_start_with_poly_data(f, proc(f: ^Fake_Tracker) {
		for {
			client, _, aerr := net.accept_tcp(f.sock)
			if sync.atomic_load(&f.stop) {
				return
			}
			if aerr != nil {
				continue
			}
			defer net.close(client)
			net.set_option(client, .Receive_Timeout, time.Second)
			buf: [2048]byte
			n, _ := net.recv_tcp(client, buf[:])
			if n < 14 || string(buf[:14]) != "GET /announce?" {
				continue
			}
			sync.atomic_add(&f.announces, 1)
			body := [?]byte{127, 0, 0, 1, u8(f.port >> 8), u8(f.port)}
			head := "HTTP/1.1 200 OK\r\nContent-Length: 33\r\nConnection: close\r\n\r\nd8:intervali1800e5:peers6:"
			net.send_tcp(client, transmute([]byte)head)
			net.send_tcp(client, body[:])
			net.send_tcp(client, {'e'})
		}
	})
}

@(private = "file")
fake_tracker_stop :: proc(f: ^Fake_Tracker) {
	sync.atomic_store(&f.stop, true)
	if c, err := net.dial_tcp(net.Endpoint{net.IP4_Loopback, f.port}); err == nil {
		net.close(c)
	}
	thread.join(f.th)
	thread.destroy(f.th)
	net.close(f.sock)
}

// add_test_torrent writes a one-piece torrent for the tracker and adds it.
@(private = "file")
add_test_torrent :: proc(t: ^testing.T, e: ^Engine, root: string, port: int) -> Torrent_ID {
	url := fmt.aprintf("http://127.0.0.1:%d/announce", port)
	defer delete(url)
	data := fmt.aprintf(
		"d8:announce%d:%s4:infod6:lengthi4e4:name1:f12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaaee",
		len(url), url,
	)
	defer delete(data)
	path, _ := filepath.join({root, "t.torrent"}, context.allocator)
	defer delete(path)
	testing.expect(t, os.write_entire_file(path, data) == nil)
	id, err := engine_add_torrent_file(e, path, root)
	testing.expect_value(t, err.kind, Error_Kind.None)
	return id
}

// Request_Allocator stands in for an HTTP connection's arena: only the thread
// that created it may use it.
@(private = "file")
Request_Allocator :: struct {
	owner:   int,
	backing: mem.Allocator,
	misuses: int,
}

@(private = "file")
request_allocator_proc :: proc(
	data: rawptr, mode: runtime.Allocator_Mode, size, alignment: int,
	old_memory: rawptr, old_size: int, loc := #caller_location,
) -> ([]byte, runtime.Allocator_Error) {
	r := cast(^Request_Allocator)data
	if sync.current_thread_id() != r.owner {
		sync.atomic_add(&r.misuses, 1)
	}
	return r.backing.procedure(r.backing.data, mode, size, alignment, old_memory, old_size, loc)
}

@(test)
worker_does_not_use_the_callers_temp_allocator :: proc(t: ^testing.T) {
	context.allocator = runtime.heap_allocator() // shared between threads
	root, _ := os.make_directory_temp("", "avalanche-session-*", context.allocator)
	defer delete(root)
	defer os.remove_all(root)
	tracker: Fake_Tracker
	fake_tracker_start(t, &tracker)
	defer fake_tracker_stop(&tracker)

	request := Request_Allocator{owner = sync.current_thread_id(), backing = runtime.heap_allocator()}
	e := engine_make(46881, false)
	engine_set_download_dir(e, root) // the default is the real downloads folder
	{
		context.temp_allocator = {request_allocator_proc, &request}
		id := add_test_torrent(t, e, root, tracker.port)
		start := time.tick_now()
		for sync.atomic_load(&tracker.announces) == 0 && time.tick_since(start) < 10 * time.Second {
			time.sleep(20 * time.Millisecond)
		}
		engine_stop(e, id)
		engine_remove_async(e, id)
	}
	engine_destroy(e) // must outlast the removal still in progress

	testing.expect(t, sync.atomic_load(&tracker.announces) > 0, "the tracker was never contacted")
	testing.expect_value(t, sync.atomic_load(&request.misuses), 0)
}

// expect_prompt_stop shuts down an engine whose torrent is downloading. With
// `silent_peer`, an inbound peer has completed its handshake and said no more.
@(private = "file")
expect_prompt_stop :: proc(t: ^testing.T, port: u16, silent_peer: bool) {
	context.allocator = runtime.heap_allocator()
	root, _ := os.make_directory_temp("", "avalanche-session-*", context.allocator)
	defer delete(root)
	defer os.remove_all(root)
	tracker: Fake_Tracker
	fake_tracker_start(t, &tracker)
	defer fake_tracker_stop(&tracker)

	e := engine_make(port, false)
	engine_set_download_dir(e, root) // the default is the real downloads folder
	id := add_test_torrent(t, e, root, tracker.port)
	start := time.tick_now()
	state: Torrent_State
	for state != .Downloading && time.tick_since(start) < 15 * time.Second {
		time.sleep(20 * time.Millisecond)
		st, _ := engine_status(e, id)
		state = st.state
		status_destroy(&st)
	}
	testing.expect_value(t, state, Torrent_State.Downloading)

	sock: net.TCP_Socket // stays open until after the shutdown
	defer if silent_peer {
		net.close(sock)
	}
	if silent_peer {
		derr: net.Network_Error
		sock, derr = net.dial_tcp(net.Endpoint{net.IP4_Loopback, int(port)})
		testing.expect(t, derr == nil)
		net.set_option(sock, .Receive_Timeout, 5 * time.Second)
		hello, _ := peer.encode_handshake(peer.make_handshake(transmute([20]u8)e.torrents[id].meta.info_hash, {}))
		defer delete(hello)
		net.send_tcp(sock, hello)
		reply: [peer.HANDSHAKE_SIZE]byte
		n, _ := net.recv_tcp(sock, reply[:])
		testing.expect(t, n > 0, "the torrent did not answer the handshake")
	}
	time.sleep(300 * time.Millisecond) // let every thread reach its wait

	start = time.tick_now()
	engine_destroy(e)
	took := time.tick_since(start)
	testing.expectf(t, took < 10 * time.Second, "shutdown took %v", took)
}

@(test)
stopping_a_downloading_torrent_is_prompt :: proc(t: ^testing.T) {
	expect_prompt_stop(t, 46882, false)
}

@(test)
stopping_with_a_silent_peer_is_prompt :: proc(t: ^testing.T) {
	expect_prompt_stop(t, 46884, true)
}

@(test)
bad_magnet_error_can_be_freed :: proc(t: ^testing.T) {
	track: mem.Tracking_Allocator
	mem.tracking_allocator_init(&track, context.allocator)
	defer mem.tracking_allocator_destroy(&track)
	track.bad_free_callback = mem.tracking_allocator_bad_free_callback_add_to_array
	alloc := mem.tracking_allocator(&track)

	client: Client
	_, err := add_magnet(&client, "nope", alloc)
	testing.expect_value(t, err.kind, Error_Kind.Invalid)
	testing.expect_value(t, error_string(err), "not a magnet URI")
	delete(err.message, alloc)
	testing.expect_value(t, len(track.bad_free_array), 0)
	testing.expect_value(t, len(track.allocation_map), 0)
}

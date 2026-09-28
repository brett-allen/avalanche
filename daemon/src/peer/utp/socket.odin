/*
	The µTP UDP socket: one datagram socket, one reader thread, and a table of
	streams keyed by the connection id we receive on.

	Port limitation: the DHT owns the configured UDP port (session.client_make
	hands it to dht.node_make) and this package must not take it over, so the
	shared socket binds an ephemeral port by default. That is enough for
	outbound µTP, which is the realistic scope here; inbound µTP only works when
	something calls listen with a port of its own, and nothing does yet.
*/
package utp

import "core:crypto"
import "core:log"
import "core:mem"
import "core:net"
import "core:sync"
import "core:thread"
import "core:time"

Socket :: struct {
	udp:       net.UDP_Socket,
	port:      u16,
	listening: bool,
	running:   bool,
	mu:        sync.Mutex, // guards streams, incoming, and every Stream field
	streams:   map[u16]^Stream,
	incoming:  [dynamic]^Stream,
	reader:    ^thread.Thread,
	allocator: mem.Allocator,
}

@(private)
shared: ^Socket

@(private)
shared_mu: sync.Mutex

/*
	listen binds the shared socket to a known port so inbound ST_SYN packets can
	become streams. It fails if the socket already exists on another port,
	because rebinding would drop live streams.
*/
listen :: proc(port: u16, allocator := context.allocator) -> Error {
	if port == 0 {
		return utp_fail(.Invalid, "µTP listen needs a fixed port", allocator)
	}
	sk, err := socket_ensure(port, allocator)
	if err.kind != .None {
		return err
	}
	if !sk.listening {
		return utp_fail(.Init_Failed, "µTP socket already bound to another port", allocator)
	}
	log.debugf("utp: listening on udp port %d", sk.port)
	return {}
}

@(private)
socket_ensure :: proc(port: u16, allocator := context.allocator) -> (sk: ^Socket, err: Error) {
	sync.lock(&shared_mu)
	defer sync.unlock(&shared_mu)

	if shared != nil {
		return shared, {}
	}

	udp, serr := net.make_unbound_udp_socket(.IP4)
	if serr != nil {
		return nil, utp_fail(.Init_Failed, "could not open µTP UDP socket", allocator)
	}
	bind_ep := net.Endpoint {
		address = net.IP4_Any,
		port    = int(port),
	}
	if berr := net.bind(udp, bind_ep); berr != nil {
		bind_ep.port = 0
		if berr2 := net.bind(udp, bind_ep); berr2 != nil {
			net.close(udp)
			return nil, utp_fail(.Init_Failed, "could not bind µTP UDP socket", allocator)
		}
	}

	sk = new(Socket, allocator)
	sk.udp = udp
	sk.allocator = allocator
	sk.streams = make(map[u16]^Stream, 16, allocator)
	sk.incoming = make([dynamic]^Stream, 0, 4, allocator)
	sk.running = true
	if local, lerr := net.bound_endpoint(udp); lerr == nil {
		sk.port = u16(local.port)
	}
	sk.listening = port != 0 && sk.port == port

	_ = net.set_option(udp, .Receive_Timeout, READ_TIMEOUT)

	sk.reader = thread.create(reader_worker)
	sk.reader.data = sk
	thread.start(sk.reader)

	shared = sk
	log.debugf("utp: socket bound on udp port %d", sk.port)
	return sk, {}
}

@(private)
reader_worker :: proc(t: ^thread.Thread) {
	sk := cast(^Socket)t.data
	buf := make([]byte, 64 * 1024, sk.allocator)
	defer delete(buf, sk.allocator)

	for sync.atomic_load(&sk.running) {
		n, source, rerr := net.recv_udp(sk.udp, buf)
		if rerr == nil && n >= HEADER_SIZE {
			socket_dispatch(sk, buf[:n], source)
		} else if rerr != nil {
			// Receive_Timeout paces the loop; any other error is also transient
			// from our point of view, so back off a little and retry.
			time.sleep(POLL_INTERVAL)
		}
		socket_tick(sk)
	}
}

@(private)
socket_dispatch :: proc(sk: ^Socket, data: []byte, source: net.Endpoint) {
	h, payload, ok := packet_decode(data)
	if !ok {
		return
	}

	sync.lock(&sk.mu)
	defer sync.unlock(&sk.mu)

	s, found := sk.streams[h.connection_id]
	if !found {
		if h.kind == .Syn {
			socket_accept_syn(sk, h, source)
		} else if h.kind != .Reset {
			socket_reject(sk, h, source)
		}
		return
	}
	if !endpoint_equal(s.remote, source) {
		return
	}
	stream_on_packet(s, h, payload)
}

@(private)
socket_tick :: proc(sk: ^Socket) {
	sync.lock(&sk.mu)
	defer sync.unlock(&sk.mu)

	for _, s in sk.streams {
		stream_tick(s)
	}
}

// socket_accept_syn turns an unknown connection id carrying ST_SYN into an
// inbound stream: the peer's id becomes ours to send on, its successor the one
// we receive on.
@(private)
socket_accept_syn :: proc(sk: ^Socket, h: Header, source: net.Endpoint) {
	if !sk.listening || len(sk.incoming) >= INCOMING_LIMIT {
		return
	}
	recv_id := h.connection_id + 1
	if recv_id in sk.streams {
		return
	}

	s := stream_new(sk, source, recv_id, h.connection_id)
	s.seq_nr = random_u16()
	s.ack_nr = h.seq_nr
	s.state = .Connected
	s.reply_micro = now_micros() - h.timestamp
	s.peer_wnd = h.wnd_size
	append(&sk.incoming, s)

	stream_send_state(s)
	log.debugf("utp: accepted cid=%d/%d", s.recv_id, s.send_id)
}

// socket_reject answers a packet for a connection we do not have so the peer
// tears its side down instead of retransmitting.
@(private)
socket_reject :: proc(sk: ^Socket, h: Header, source: net.Endpoint) {
	buf: [HEADER_SIZE]byte
	out := Header {
		kind           = .Reset,
		connection_id  = h.connection_id,
		timestamp      = now_micros(),
		timestamp_diff = now_micros() - h.timestamp,
		seq_nr         = random_u16(),
		ack_nr         = h.seq_nr,
	}
	header_encode(out, buf[:])
	_, _ = net.send_udp(sk.udp, buf[:], source)
}

@(private)
socket_free_id :: proc(sk: ^Socket) -> u16 {
	for _ in 0 ..< 64 {
		id := random_u16()
		if id == 0 || id == max(u16) {
			continue
		}
		if id not_in sk.streams && (id + 1) not_in sk.streams {
			return id
		}
	}
	for id in u16(1) ..< max(u16) {
		if id not_in sk.streams && (id + 1) not_in sk.streams {
			return id
		}
	}
	return 0
}

@(private)
random_u16 :: proc() -> u16 {
	buf: [2]byte
	crypto.rand_bytes(buf[:])
	return get_u16(buf[:])
}

@(private)
endpoint_equal :: proc(a, b: net.Endpoint) -> bool {
	return a.port == b.port && a.address == b.address
}

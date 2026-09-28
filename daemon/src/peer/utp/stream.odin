/*
	µTP stream state: sequence numbers, the unacked window, the reorder buffer,
	and the blocking API the peer layer drives.

	Every Stream field is guarded by the owning Socket's mutex, so the reader
	thread and the peer worker never touch state at the same time. The blocking
	calls poll that state rather than parking on a condition variable, which is
	what makes stream_shutdown a plain flag.
*/
package utp

import "core:log"
import "core:mem"
import "core:net"
import "core:sync"
import "core:time"

Stream_State :: enum {
	Syn_Sent,
	Connected,
	Fin_Sent,
	Failed,
	Closed,
}

@(private)
Outgoing :: struct {
	seq:     u16,
	packet:  []byte, // whole datagram, kept ready for retransmission
	sent_at: time.Tick,
	tries:   int,
}

Stream :: struct {
	sock:         ^Socket,
	remote:       net.Endpoint,
	recv_id:      u16,
	send_id:      u16,
	state:        Stream_State,
	failure:      Error_Kind,

	seq_nr:       u16, // next sequence number we will send
	ack_nr:       u16, // last sequence number received in order
	peer_wnd:     u32,
	reply_micro:  u32, // goes out as timestamp_difference_microseconds
	rto:          time.Duration,
	last_send:    time.Tick,

	unacked:      [dynamic]Outgoing,
	reorder:      map[u16][]byte,
	rx:           [dynamic]byte,

	got_fin:      bool,
	fin_seq:      u16,
	eof:          bool,
	stopping:     bool,

	recv_timeout: time.Duration,
	send_timeout: time.Duration,
	allocator:    mem.Allocator,
}

/*
	dial opens an outbound stream: pick the id we receive on, send ST_SYN on it
	with seq_nr 1, and wait for the peer's ST_STATE to learn its sequence number.
	The SYN is retried with exponential backoff until the deadline.
*/
dial :: proc(ep: net.Endpoint, timeout: time.Duration, allocator := context.allocator) -> (s: ^Stream, err: Error) {
	if _, ok := ep.address.(net.IP4_Address); !ok {
		return nil, utp_fail(.Invalid, "µTP supports IPv4 peers only", allocator)
	}

	sk, serr := socket_ensure(0, allocator)
	if serr.kind != .None {
		return nil, serr
	}

	deadline := CONNECT_TIMEOUT
	if timeout > 0 && timeout < deadline {
		deadline = timeout
	}

	sync.lock(&sk.mu)
	recv_id := socket_free_id(sk)
	s = stream_new(sk, ep, recv_id, recv_id + 1)
	s.seq_nr = 1
	s.state = .Syn_Sent
	stream_send_syn(s)
	sync.unlock(&sk.mu)

	log.debugf("utp: syn %s cid=%d", net.endpoint_to_string(ep, context.temp_allocator), s.recv_id)

	backoff := RTO_INITIAL
	start := time.tick_now()
	for time.tick_since(start) < deadline {
		time.sleep(POLL_INTERVAL)

		sync.lock(&sk.mu)
		state := s.state
		failure := s.failure
		if state == .Syn_Sent && failure == .None && time.tick_since(s.last_send) >= backoff {
			stream_send_syn(s)
			backoff = min(backoff * 2, RTO_MAX)
		}
		sync.unlock(&sk.mu)

		if failure != .None {
			stream_close(s)
			return nil, failure_error(failure, allocator)
		}
		if state == .Connected {
			log.debugf("utp: connected %s cid=%d/%d",
				net.endpoint_to_string(ep, context.temp_allocator), s.recv_id, s.send_id)
			return s, {}
		}
	}

	stream_close(s)
	return nil, utp_fail(.Timeout, "µTP connect timed out", allocator)
}

/*
	accept hands over an inbound stream. It only ever produces one when listen
	was called with a port of its own; otherwise it fails immediately so the
	caller can go back to polling TCP.
*/
accept :: proc(
	timeout: time.Duration,
	allocator := context.allocator,
) -> (
	s: ^Stream,
	ep: net.Endpoint,
	err: Error,
) {
	sync.lock(&shared_mu)
	sk := shared
	sync.unlock(&shared_mu)

	if sk == nil || !sk.listening {
		return nil, {}, utp_fail(.Closed, "µTP is not listening", allocator)
	}

	start := time.tick_now()
	for {
		sync.lock(&sk.mu)
		if len(sk.incoming) > 0 {
			s = sk.incoming[0]
			ordered_remove(&sk.incoming, 0)
			ep = s.remote
			sync.unlock(&sk.mu)
			return s, ep, {}
		}
		sync.unlock(&sk.mu)

		if time.tick_since(start) >= timeout {
			return nil, {}, utp_fail(.Timeout, "µTP accept timed out", allocator)
		}
		time.sleep(POLL_INTERVAL)
	}
}

// stream_allocator exposes the allocator a stream's error messages come from,
// since stream_send and stream_recv take no allocator of their own.
stream_allocator :: proc(s: ^Stream) -> mem.Allocator {
	return s.allocator if s != nil else context.allocator
}

stream_remote :: proc(s: ^Stream) -> net.Endpoint {
	return s.remote if s != nil else net.Endpoint{}
}

stream_send :: proc(s: ^Stream, data: []byte) -> (n: int, err: Error) {
	if s == nil {
		return 0, utp_fail(.Invalid, "nil µTP stream")
	}
	if len(data) == 0 {
		return 0, {}
	}

	sk := s.sock
	start := time.tick_now()
	for {
		sync.lock(&sk.mu)
		if s.failure != .None {
			failure := s.failure
			sync.unlock(&sk.mu)
			return 0, failure_error(failure, s.allocator)
		}
		if s.state != .Connected {
			sync.unlock(&sk.mu)
			return 0, utp_fail(.Closed, "µTP stream is not connected", s.allocator)
		}
		stopping := s.stopping
		room := stream_send_room(s)
		if !stopping && room > 0 {
			limit := min(len(data), room)
			for n < limit {
				chunk := min(MAX_PAYLOAD, limit - n)
				if !stream_push_data(s, data[n:n + chunk]) {
					break
				}
				n += chunk
			}
			sync.unlock(&sk.mu)
			if n == 0 {
				return 0, utp_fail(.Network, "µTP send failed", s.allocator)
			}
			return n, {}
		}
		sync.unlock(&sk.mu)

		if stopping {
			return 0, utp_fail(.Cancelled, "µTP stream shut down", s.allocator)
		}
		if time.tick_since(start) >= s.send_timeout {
			return 0, utp_fail(.Timeout, "µTP send timed out", s.allocator)
		}
		time.sleep(POLL_INTERVAL)
	}
}

// stream_recv returns 0 with no error once the peer's ST_FIN has been delivered
// in order, matching a clean TCP EOF.
stream_recv :: proc(s: ^Stream, data: []byte) -> (n: int, err: Error) {
	if s == nil {
		return 0, utp_fail(.Invalid, "nil µTP stream")
	}
	if len(data) == 0 {
		return 0, {}
	}

	sk := s.sock
	start := time.tick_now()
	for {
		sync.lock(&sk.mu)
		if len(s.rx) > 0 {
			n = min(len(data), len(s.rx))
			copy(data[:n], s.rx[:n])
			remaining := len(s.rx) - n
			if remaining > 0 {
				copy(s.rx[:remaining], s.rx[n:])
			}
			resize(&s.rx, remaining)
			sync.unlock(&sk.mu)
			return n, {}
		}
		if s.eof {
			sync.unlock(&sk.mu)
			return 0, {}
		}
		if s.failure != .None {
			failure := s.failure
			sync.unlock(&sk.mu)
			return 0, failure_error(failure, s.allocator)
		}
		stopping := s.stopping
		sync.unlock(&sk.mu)

		if stopping {
			return 0, utp_fail(.Cancelled, "µTP stream shut down", s.allocator)
		}
		if time.tick_since(start) >= s.recv_timeout {
			return 0, utp_fail(.Timeout, "µTP receive timed out", s.allocator)
		}
		time.sleep(POLL_INTERVAL)
	}
}

stream_set_timeout :: proc(s: ^Stream, recv_timeout, send_timeout: time.Duration) {
	if s == nil {
		return
	}
	sync.lock(&s.sock.mu)
	defer sync.unlock(&s.sock.mu)

	s.recv_timeout = recv_timeout if recv_timeout > 0 else DEFAULT_TIMEOUT
	s.send_timeout = send_timeout if send_timeout > 0 else DEFAULT_TIMEOUT
}

// stream_shutdown unblocks a parked stream_recv without freeing anything.
stream_shutdown :: proc(s: ^Stream) {
	if s == nil {
		return
	}
	sync.lock(&s.sock.mu)
	defer sync.unlock(&s.sock.mu)

	s.stopping = true
}

stream_close :: proc(s: ^Stream) {
	if s == nil {
		return
	}
	sk := s.sock
	sync.lock(&sk.mu)
	defer sync.unlock(&sk.mu)

	if s.state == .Connected {
		stream_send_fin(s)
	}
	stream_release(s)
}

@(private)
stream_new :: proc(sk: ^Socket, ep: net.Endpoint, recv_id, send_id: u16) -> ^Stream {
	s := new(Stream, sk.allocator)
	s.sock = sk
	s.remote = ep
	s.recv_id = recv_id
	s.send_id = send_id
	s.peer_wnd = MAX_PAYLOAD
	s.rto = RTO_INITIAL
	s.recv_timeout = DEFAULT_TIMEOUT
	s.send_timeout = DEFAULT_TIMEOUT
	s.allocator = sk.allocator
	s.unacked = make([dynamic]Outgoing, 0, 8, sk.allocator)
	s.reorder = make(map[u16][]byte, 16, sk.allocator)
	s.rx = make([dynamic]byte, 0, 4096, sk.allocator)
	sk.streams[recv_id] = s
	return s
}

@(private)
stream_release :: proc(s: ^Stream) {
	sk := s.sock
	if existing, found := sk.streams[s.recv_id]; found && existing == s {
		delete_key(&sk.streams, s.recv_id)
	}
	for i in 0 ..< len(sk.incoming) {
		if sk.incoming[i] == s {
			ordered_remove(&sk.incoming, i)
			break
		}
	}
	for o in s.unacked {
		delete(o.packet, s.allocator)
	}
	delete(s.unacked)
	for _, buf in s.reorder {
		delete(buf, s.allocator)
	}
	delete(s.reorder)
	delete(s.rx)
	free(s, s.allocator)
}

@(private)
stream_header :: proc(s: ^Stream, kind: Packet_Type) -> Header {
	return Header {
		kind = kind,
		connection_id = s.send_id,
		timestamp = now_micros(),
		timestamp_diff = s.reply_micro,
		wnd_size = stream_window(s),
		seq_nr = s.seq_nr,
		ack_nr = s.ack_nr,
	}
}

@(private)
stream_window :: proc(s: ^Stream) -> u32 {
	used := u32(len(s.rx))
	return RECV_WINDOW - used if used < RECV_WINDOW else 0
}

// stream_send_syn advertises the id we receive on, which is the one exception
// to connection_id carrying the id we send on.
@(private)
stream_send_syn :: proc(s: ^Stream) {
	buf: [HEADER_SIZE]byte
	h := stream_header(s, .Syn)
	h.connection_id = s.recv_id
	h.seq_nr = 1
	h.ack_nr = 0
	header_encode(h, buf[:])
	_, _ = net.send_udp(s.sock.udp, buf[:], s.remote)
	s.last_send = time.tick_now()
}

@(private)
stream_send_state :: proc(s: ^Stream) {
	buf: [HEADER_SIZE]byte
	header_encode(stream_header(s, .State), buf[:])
	_, _ = net.send_udp(s.sock.udp, buf[:], s.remote)
	s.last_send = time.tick_now()
}

// stream_send_fin is best effort: close does not wait for the FIN to be acked.
@(private)
stream_send_fin :: proc(s: ^Stream) {
	buf: [HEADER_SIZE]byte
	header_encode(stream_header(s, .Fin), buf[:])
	_, _ = net.send_udp(s.sock.udp, buf[:], s.remote)
	s.seq_nr += 1
	s.state = .Fin_Sent
}

@(private)
stream_push_data :: proc(s: ^Stream, payload: []byte) -> bool {
	packet := make([]byte, HEADER_SIZE + len(payload), s.allocator)
	header_encode(stream_header(s, .Data), packet)
	copy(packet[HEADER_SIZE:], payload)

	if _, serr := net.send_udp(s.sock.udp, packet, s.remote); serr != nil {
		delete(packet, s.allocator)
		return false
	}
	append(&s.unacked, Outgoing{seq = s.seq_nr, packet = packet, sent_at = time.tick_now()})
	s.seq_nr += 1
	s.last_send = time.tick_now()
	return true
}

/*
	stream_send_room is the whole congestion controller: a fixed packet cap
	clamped by the peer's advertised wnd_size, with a one packet probe when the
	peer has closed its window.

	TODO: LEDBAT delay-based congestion control (BEP 29)
*/
@(private)
stream_send_room :: proc(s: ^Stream) -> int {
	if len(s.unacked) >= SEND_WINDOW_PACKETS {
		return 0
	}
	in_flight := 0
	for o in s.unacked {
		in_flight += len(o.packet) - HEADER_SIZE
	}
	if s.peer_wnd == 0 {
		return MAX_PAYLOAD if in_flight == 0 else 0
	}
	limit := min(int(s.peer_wnd), SEND_WINDOW_PACKETS * MAX_PAYLOAD)
	return limit - in_flight if in_flight < limit else 0
}

// stream_on_packet runs on the reader thread with the socket mutex held.
@(private)
stream_on_packet :: proc(s: ^Stream, h: Header, payload: []byte) {
	s.reply_micro = now_micros() - h.timestamp
	s.peer_wnd = h.wnd_size

	if h.kind == .Reset {
		s.failure = .Refused
		s.state = .Failed
		log.debugf("utp: reset cid=%d", s.recv_id)
		return
	}

	if s.state == .Syn_Sent {
		if h.kind != .State {
			return
		}
		// The peer's ST_STATE carries the sequence number its first data packet
		// will use, so we have acked everything before it.
		s.ack_nr = h.seq_nr - 1
		s.seq_nr = 2
		s.state = .Connected
		s.rto = RTO_INITIAL
		return
	}

	if h.kind == .Syn {
		// A retransmitted SYN for a stream we already set up.
		stream_send_state(s)
		return
	}

	stream_ack_upto(s, h.ack_nr)

	#partial switch h.kind {
	case .Data:
		stream_deliver(s, h.seq_nr, payload)
		stream_send_state(s)
	case .Fin:
		s.got_fin = true
		s.fin_seq = h.seq_nr
		stream_deliver(s, h.seq_nr, nil)
		stream_send_state(s)
	}

	if s.got_fin && seq_delta(s.ack_nr, s.fin_seq) >= 0 {
		s.eof = true
	}
}

@(private)
stream_ack_upto :: proc(s: ^Stream, ack_nr: u16) {
	acked := false
	for i := 0; i < len(s.unacked); {
		if seq_delta(ack_nr, s.unacked[i].seq) >= 0 {
			delete(s.unacked[i].packet, s.allocator)
			ordered_remove(&s.unacked, i)
			acked = true
			continue
		}
		i += 1
	}
	if acked {
		s.rto = RTO_INITIAL
	}
}

// stream_deliver appends in-order payload and parks anything ahead of the hole
// in the reorder buffer. A nil payload is the sequence number an ST_FIN burns.
@(private)
stream_deliver :: proc(s: ^Stream, seq: u16, payload: []byte) {
	delta := seq_delta(seq, s.ack_nr + 1)
	if delta < 0 {
		return
	}
	if delta == 0 {
		if len(payload) > 0 {
			append(&s.rx, ..payload)
		}
		s.ack_nr = seq
		stream_drain_reorder(s)
		return
	}
	if delta >= REORDER_LIMIT || seq in s.reorder {
		return
	}
	held: []byte
	if len(payload) > 0 {
		held = make([]byte, len(payload), s.allocator)
		copy(held, payload)
	}
	s.reorder[seq] = held
}

@(private)
stream_drain_reorder :: proc(s: ^Stream) {
	for {
		next := s.ack_nr + 1
		held, found := s.reorder[next]
		if !found {
			break
		}
		if len(held) > 0 {
			append(&s.rx, ..held)
			delete(held, s.allocator)
		}
		delete_key(&s.reorder, next)
		s.ack_nr = next
	}
}

// stream_tick retransmits the oldest unacked packets; called on every reader
// loop iteration with the socket mutex held.
@(private)
stream_tick :: proc(s: ^Stream) {
	if s.state == .Failed || s.state == .Closed {
		return
	}
	if s.state == .Syn_Sent {
		// dial drives the SYN backoff itself.
		return
	}

	now := time.tick_now()
	for i in 0 ..< len(s.unacked) {
		o := &s.unacked[i]
		if time.tick_diff(o.sent_at, now) < s.rto {
			continue
		}
		if o.tries >= MAX_RETRANSMITS {
			s.failure = .Timeout
			s.state = .Failed
			log.debugf("utp: giving up on cid=%d after %d retransmits", s.recv_id, o.tries)
			return
		}
		o.tries += 1
		o.sent_at = now
		stream_refresh(s, o.packet)
		_, _ = net.send_udp(s.sock.udp, o.packet, s.remote)
		s.rto = min(s.rto * 2, RTO_MAX)
	}
}

// stream_refresh restamps a cached packet so the peer's delay samples stay
// meaningful across a retransmission.
@(private)
stream_refresh :: proc(s: ^Stream, packet: []byte) {
	put_u32(packet[4:], now_micros())
	put_u32(packet[8:], s.reply_micro)
	put_u32(packet[12:], stream_window(s))
	put_u16(packet[18:], s.ack_nr)
}

@(private)
failure_error :: proc(kind: Error_Kind, allocator := context.allocator) -> Error {
	#partial switch kind {
	case .Refused:
		return utp_fail(.Refused, "µTP stream reset by peer", allocator)
	case .Timeout:
		return utp_fail(.Timeout, "µTP stream timed out", allocator)
	case .Closed:
		return utp_fail(.Closed, "µTP stream closed", allocator)
	}
	return utp_fail(kind, "µTP stream failed", allocator)
}

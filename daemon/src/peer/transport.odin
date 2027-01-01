/*
	Peer transport abstraction.

	Every peer byte stream goes through Peer_Stream so the wire code does not
	care whether it sits on TCP, µTP (BEP 29), or an MSE-encrypted (BEP 8)
	channel. Transports register themselves at startup; a nil backend simply
	means the feature is unavailable and dial_stream falls back to plain TCP /
	plaintext, matching Transmission's "prefer, don't require" behaviour.

	Peer_Stream is not safe to copy once in use — always pass ^Peer_Stream.
*/
package peer

import "core:log"
import "core:mem"
import "core:net"
import "core:time"

Peer_Transport :: enum {
	TCP,
	UTP,
}

Peer_Stream :: struct {
	transport: Peer_Transport,
	tcp:       net.TCP_Socket, // valid when transport == .TCP
	impl:      rawptr, // µTP backend handle when transport == .UTP
	mse:       rawptr, // MSE state when encrypted, nil for plaintext
	remote:    net.Endpoint,
	pushback:  [dynamic]byte, // bytes read ahead while negotiating transport
	deadline:  time.Tick, // when set, reads fail after this instant
	allocator: mem.Allocator,
}

// Dial_Options mirrors Transmission's preference model: ask for the better
// transport, accept the plain one.
Dial_Options :: struct {
	prefer_utp: bool,
	prefer_mse: bool,
	info_hash:  [20]u8,
	timeout:    time.Duration,
}

/*
	µTP backend (owned by the µTP package adapter).

	The adapter lives in package peer, imports avalanche:peer/utp, and installs
	itself with register_utp_backend from an @(init) proc.
*/
Utp_Backend :: struct {
	listen:      proc(port: u16, allocator: mem.Allocator) -> Error,
	dial:        proc(ep: net.Endpoint, timeout: time.Duration, allocator: mem.Allocator) -> (rawptr, Error),
	accept:      proc(timeout: time.Duration, allocator: mem.Allocator) -> (rawptr, net.Endpoint, Error),
	send:        proc(impl: rawptr, data: []byte) -> (int, Error),
	recv:        proc(impl: rawptr, data: []byte) -> (int, Error),
	set_timeout: proc(impl: rawptr, recv_timeout, send_timeout: time.Duration),
	shutdown:    proc(impl: rawptr), // unblock a pending recv, do not free
	close:       proc(impl: rawptr, allocator: mem.Allocator),
}

/*
	MSE backend (owned by the MSE package adapter).

	wrap/accept_wrap run the key exchange over stream_send_raw / stream_recv_raw
	and must buffer any bytes they read past the end of the exchange, because the
	BitTorrent handshake follows immediately. accept_wrap may return a nil state
	with no error to report "this peer spoke plaintext"; in that case it must hand
	the bytes it consumed back via stream_pushback.
*/
Mse_Backend :: struct {
	wrap:        proc(s: ^Peer_Stream, info_hash: [20]u8, allocator: mem.Allocator) -> (rawptr, Error),
	accept_wrap: proc(s: ^Peer_Stream, info_hash: [20]u8, allocator: mem.Allocator) -> (rawptr, Error),
	send:        proc(s: ^Peer_Stream, state: rawptr, data: []byte) -> (int, Error),
	recv:        proc(s: ^Peer_Stream, state: rawptr, data: []byte) -> (int, Error),
	close:       proc(state: rawptr, allocator: mem.Allocator),
}

@(private)
utp_backend: Utp_Backend

@(private)
mse_backend: Mse_Backend

register_utp_backend :: proc(b: Utp_Backend) {
	utp_backend = b
	log.debug("peer: µTP transport registered")
}

register_mse_backend :: proc(b: Mse_Backend) {
	mse_backend = b
	log.debug("peer: MSE transport registered")
}

utp_available :: proc() -> bool {
	return utp_backend.dial != nil
}

mse_available :: proc() -> bool {
	return mse_backend.wrap != nil
}

transport_string :: proc(t: Peer_Transport) -> string {
	switch t {
	case .TCP:
		return "tcp"
	case .UTP:
		return "utp"
	}
	return "?"
}

stream_from_tcp :: proc(sock: net.TCP_Socket, remote := net.Endpoint{}, allocator := context.allocator) -> Peer_Stream {
	return Peer_Stream{transport = .TCP, tcp = sock, remote = remote, allocator = allocator}
}

stream_is_encrypted :: proc(s: ^Peer_Stream) -> bool {
	return s != nil && s.mse != nil
}

// stream_label describes the negotiated transport for logs and the UI, e.g.
// "utp/E" the way Transmission shows T and E flags.
stream_label :: proc(s: ^Peer_Stream) -> string {
	if s == nil {
		return "?"
	}
	if s.mse != nil {
		return "utp/E" if s.transport == .UTP else "tcp/E"
	}
	return transport_string(s.transport)
}

// stream_pushback returns already-read plaintext bytes to the front of the
// stream so the next reader sees them first.
stream_pushback :: proc(s: ^Peer_Stream, data: []byte) {
	if s == nil || len(data) == 0 {
		return
	}
	if s.pushback == nil {
		s.pushback.allocator = s.allocator
	}
	// Prepend: existing pushback is older than nothing, but data was read first.
	old := len(s.pushback)
	resize(&s.pushback, old + len(data))
	if old > 0 {
		copy(s.pushback[len(data):], s.pushback[:old])
	}
	copy(s.pushback[:len(data)], data)
}

@(private)
stream_drain_pushback :: proc(s: ^Peer_Stream, data: []byte) -> int {
	if len(s.pushback) == 0 || len(data) == 0 {
		return 0
	}
	n := min(len(s.pushback), len(data))
	copy(data[:n], s.pushback[:n])
	remaining := len(s.pushback) - n
	if remaining > 0 {
		copy(s.pushback[:remaining], s.pushback[n:])
	}
	resize(&s.pushback, remaining)
	return n
}

// stream_send_raw / stream_recv_raw bypass MSE. Only the MSE backend and the
// transport negotiation should use them.
stream_send_raw :: proc(s: ^Peer_Stream, data: []byte) -> (n: int, err: Error) {
	if s == nil {
		return 0, peer_fail(.Invalid, "nil peer stream", context.allocator)
	}
	switch s.transport {
	case .TCP:
		sent, serr := net.send_tcp(s.tcp, data)
		if serr != nil {
			return sent, peer_fail(.IO, "peer send failed", s.allocator)
		}
		return sent, {}
	case .UTP:
		if utp_backend.send == nil {
			return 0, peer_fail(.IO, "µTP backend missing", s.allocator)
		}
		return utp_backend.send(s.impl, data)
	}
	return 0, peer_fail(.Invalid, "unknown peer transport", s.allocator)
}

stream_recv_raw :: proc(s: ^Peer_Stream, data: []byte) -> (n: int, err: Error) {
	if s == nil {
		return 0, peer_fail(.Invalid, "nil peer stream", context.allocator)
	}
	if got := stream_drain_pushback(s, data); got > 0 {
		return got, {}
	}
	if s.deadline != {} {
		left := time.tick_diff(time.tick_now(), s.deadline)
		if left < time.Millisecond { // a zero socket timeout would mean "wait forever"
			return 0, peer_fail(.Timeout, "peer handshake timed out", s.allocator)
		}
		stream_set_timeout(s, left, left)
	}
	switch s.transport {
	case .TCP:
		got, rerr := net.recv_tcp(s.tcp, data)
		// An expired Receive_Timeout is reported as .Would_Block on POSIX.
		if rerr == .Timeout || rerr == .Would_Block {
			return got, peer_fail(.Timeout, "peer receive timed out", s.allocator)
		}
		if rerr != nil {
			return got, peer_fail(.IO, "peer receive failed", s.allocator)
		}
		return got, {}
	case .UTP:
		if utp_backend.recv == nil {
			return 0, peer_fail(.IO, "µTP backend missing", s.allocator)
		}
		return utp_backend.recv(s.impl, data)
	}
	return 0, peer_fail(.Invalid, "unknown peer transport", s.allocator)
}

stream_send :: proc(s: ^Peer_Stream, data: []byte) -> (n: int, err: Error) {
	if s != nil && s.mse != nil && mse_backend.send != nil {
		return mse_backend.send(s, s.mse, data)
	}
	return stream_send_raw(s, data)
}

stream_recv :: proc(s: ^Peer_Stream, data: []byte) -> (n: int, err: Error) {
	if s != nil && s.mse != nil && mse_backend.recv != nil {
		return mse_backend.recv(s, s.mse, data)
	}
	return stream_recv_raw(s, data)
}

stream_set_timeout :: proc(s: ^Peer_Stream, recv_timeout, send_timeout: time.Duration) {
	if s == nil {
		return
	}
	switch s.transport {
	case .TCP:
		_ = net.set_option(s.tcp, .Receive_Timeout, recv_timeout)
		_ = net.set_option(s.tcp, .Send_Timeout, send_timeout)
	case .UTP:
		if utp_backend.set_timeout != nil {
			utp_backend.set_timeout(s.impl, recv_timeout, send_timeout)
		}
	}
}

// stream_shutdown unblocks a peer worker parked in a read without freeing the
// stream, so Stop stays responsive.
stream_shutdown :: proc(s: ^Peer_Stream) {
	if s == nil {
		return
	}
	switch s.transport {
	case .TCP:
		if s.tcp != 0 {
			_ = net.shutdown(s.tcp, .Both)
		}
	case .UTP:
		if utp_backend.shutdown != nil {
			utp_backend.shutdown(s.impl)
		}
	}
}

stream_close :: proc(s: ^Peer_Stream) {
	if s == nil {
		return
	}
	if s.mse != nil && mse_backend.close != nil {
		mse_backend.close(s.mse, s.allocator)
	}
	s.mse = nil
	switch s.transport {
	case .TCP:
		if s.tcp != 0 {
			net.close(s.tcp)
			s.tcp = 0
		}
	case .UTP:
		if s.impl != nil && utp_backend.close != nil {
			utp_backend.close(s.impl, s.allocator)
		}
		s.impl = nil
	}
	delete(s.pushback)
	s.pushback = nil
}

stream_write_all :: proc(s: ^Peer_Stream, data: []byte, allocator := context.allocator) -> Error {
	sent := 0
	for sent < len(data) {
		n, err := stream_send(s, data[sent:])
		if err.kind != .None {
			return err
		}
		if n == 0 {
			return peer_fail(.IO, "peer send closed", allocator)
		}
		sent += n
	}
	return {}
}

stream_read_all :: proc(s: ^Peer_Stream, data: []byte, allocator := context.allocator) -> Error {
	got := 0
	for got < len(data) {
		n, err := stream_recv(s, data[got:])
		if err.kind != .None {
			return err
		}
		if n == 0 {
			return peer_fail(.Protocol, "peer closed connection", allocator)
		}
		got += n
	}
	return {}
}

stream_write_message :: proc(s: ^Peer_Stream, msg: Message, allocator := context.allocator) -> Error {
	data, err := encode_message(msg, allocator)
	if err.kind != .None {
		return err
	}
	defer delete(data, allocator)
	return stream_write_all(s, data, allocator)
}

stream_read_message :: proc(s: ^Peer_Stream, allocator := context.allocator) -> (msg: Message, err: Error) {
	header: [4]byte
	if herr := stream_read_all(s, header[:], allocator); herr.kind != .None {
		return {}, herr
	}
	length := u32(header[0]) << 24 | u32(header[1]) << 16 | u32(header[2]) << 8 | u32(header[3])
	if length == 0 {
		return Message{keep_alive = true}, {}
	}
	if length > MAX_MESSAGE_SIZE {
		return {}, peer_fail(.Invalid, "peer message too large", allocator)
	}
	body := make([]byte, length, allocator)
	if berr := stream_read_all(s, body, allocator); berr.kind != .None {
		delete(body, allocator)
		return {}, berr
	}
	msg.id = Message_Id(body[0])
	if length > 1 {
		msg.payload = make([]byte, int(length) - 1, allocator)
		copy(msg.payload, body[1:])
	}
	delete(body, allocator)
	return msg, {}
}

/*
	dial_stream picks the best transport the peer will accept: µTP first when
	asked and available, TCP otherwise, then MSE on top when asked and available.
	A failed MSE exchange leaves unusable bytes on the wire, so we redial
	plaintext TCP rather than retrying µTP/MSE (Transmission-style fallback).
*/
dial_stream :: proc(
	endpoint: net.Endpoint,
	opts: Dial_Options,
	allocator := context.allocator,
) -> (
	s: Peer_Stream,
	err: Error,
) {
	timeout := opts.timeout if opts.timeout > 0 else HANDSHAKE_TIMEOUT
	ep_s := net.endpoint_to_string(endpoint, context.temp_allocator)

	s, err = dial_stream_raw(endpoint, opts.prefer_utp, timeout, allocator)
	if err.kind != .None {
		log.debugf("peer: dial %s failed: %s", ep_s, error_string(err))
		return {}, err
	}

	if !opts.prefer_mse || mse_backend.wrap == nil {
		log.infof("peer: connected %s via %s", ep_s, stream_label(&s))
		return s, {}
	}

	state, werr := mse_backend.wrap(&s, opts.info_hash, allocator)
	if werr.kind == .None {
		s.mse = state
		log.infof("peer: connected %s via %s", ep_s, stream_label(&s))
		return s, {}
	}
	if werr.message != "" {
		delete(werr.message, allocator)
	}
	log.debugf("peer: MSE rejected by %s, retrying plaintext tcp", ep_s)

	stream_close(&s)
	s, err = dial_stream_raw(endpoint, false, timeout, allocator)
	if err.kind != .None {
		return {}, err
	}
	log.infof("peer: connected %s via %s (plaintext fallback)", ep_s, stream_label(&s))
	return s, {}
}

@(private)
dial_stream_raw :: proc(
	endpoint: net.Endpoint,
	prefer_utp: bool,
	timeout: time.Duration,
	allocator := context.allocator,
) -> (
	s: Peer_Stream,
	err: Error,
) {
	if prefer_utp && utp_backend.dial != nil {
		impl, uerr := utp_backend.dial(endpoint, timeout, allocator)
		if uerr.kind == .None {
			return Peer_Stream{
					transport = .UTP,
					impl = impl,
					remote = endpoint,
					allocator = allocator,
				},
				{}
		}
		if uerr.message != "" {
			delete(uerr.message, allocator)
		}
		log.debugf("peer: µTP dial %s failed, falling back to tcp",
			net.endpoint_to_string(endpoint, context.temp_allocator))
	}

	sock, cerr := dial_tcp_timeout(endpoint, timeout, allocator)
	if cerr.kind != .None {
		return {}, cerr
	}
	return stream_from_tcp(sock, endpoint, allocator), {}
}

/*
	accept_stream takes one inbound peer. TCP listeners are polled first because
	they are cheap to check; a registered µTP backend is polled for the remainder
	of the timeout. MSE-capable peers are detected by accept_wrap.

	`timeout` only covers waiting for a peer to connect. The returned stream
	carries a deadline of HANDSHAKE_TIMEOUT for everything the peer must then
	send; the caller clears it once the handshake is done.
*/
accept_stream :: proc(
	listener: net.TCP_Socket,
	timeout: time.Duration,
	info_hash: [20]u8 = {},
	prefer_mse := false,
	allocator := context.allocator,
) -> (
	s: Peer_Stream,
	err: Error,
) {
	if listener != 0 {
		half := timeout / 2 if utp_backend.accept != nil else timeout
		if half < 100 * time.Millisecond {
			half = timeout
		}
		client, aerr := accept_tcp_timeout(listener, half, allocator)
		if aerr.kind == .None {
			s = stream_from_tcp(client, net.Endpoint{}, allocator)
			return accept_negotiate(s, info_hash, prefer_mse, allocator)
		}
		if aerr.message != "" {
			delete(aerr.message, allocator)
		}
	}

	if utp_backend.accept != nil {
		impl, ep, uerr := utp_backend.accept(timeout / 2, allocator)
		if uerr.kind == .None {
			s = Peer_Stream{transport = .UTP, impl = impl, remote = ep, allocator = allocator}
			return accept_negotiate(s, info_hash, prefer_mse, allocator)
		}
		if uerr.message != "" {
			delete(uerr.message, allocator)
		}
	}
	return {}, peer_fail(.Timeout, "accept timed out", allocator)
}

@(private)
accept_negotiate :: proc(
	accepted: Peer_Stream,
	info_hash: [20]u8,
	prefer_mse: bool,
	allocator := context.allocator,
) -> (
	s: Peer_Stream,
	err: Error,
) {
	s = accepted
	s.deadline = time.tick_add(time.tick_now(), HANDSHAKE_TIMEOUT)
	stream_set_timeout(&s, HANDSHAKE_TIMEOUT, HANDSHAKE_TIMEOUT)
	if !prefer_mse || mse_backend.accept_wrap == nil {
		return s, {}
	}
	s.mse, err = mse_backend.accept_wrap(&s, info_hash, allocator)
	if err.kind != .None {
		stream_close(&s)
		return {}, err
	}
	return s, {}
}

/*
	MSE adapter.

	Package mse knows nothing about Peer_Stream — peer imports mse, so the
	dependency cannot run the other way. This file is the seam: it hands mse a
	pair of raw read/write callbacks bound to a Peer_Stream and translates
	errors in both directions.
*/
#+feature global-context
package peer

import "avalanche:peer/mse"
import "core:log"
import "core:mem"
import "core:strings"

@(init)
register_mse :: proc() {
	register_mse_backend(
		Mse_Backend{
			wrap = mse_wrap,
			accept_wrap = mse_accept_wrap,
			send = mse_send,
			recv = mse_recv,
			close = mse_close,
		},
	)
}

@(private)
mse_wrap :: proc(s: ^Peer_Stream, info_hash: [20]u8, allocator: mem.Allocator) -> (rawptr, Error) {
	state, err := mse.handshake_initiator(mse_io(s), info_hash, allocator)
	if err.kind != .None {
		return nil, mse_to_peer_error(err, allocator)
	}
	log.debugf("mse: outbound %s negotiated with %s",
		mse.method_string(mse.stream_method(state)), stream_label(s))
	return rawptr(state), {}
}

@(private)
mse_accept_wrap :: proc(s: ^Peer_Stream, info_hash: [20]u8, allocator: mem.Allocator) -> (rawptr, Error) {
	state, plaintext, err := mse.handshake_responder(mse_io(s), info_hash, allocator)
	if err.kind != .None {
		return nil, mse_to_peer_error(err, allocator)
	}
	if state == nil {
		stream_pushback(s, plaintext)
		delete(plaintext, allocator)
		return nil, {}
	}
	log.debugf("mse: inbound %s negotiated", mse.method_string(mse.stream_method(state)))
	return rawptr(state), {}
}

@(private)
mse_send :: proc(s: ^Peer_Stream, state: rawptr, data: []byte) -> (int, Error) {
	n, err := mse.stream_send((^mse.Stream)(state), mse_io(s), data)
	return n, mse_to_peer_error(err, s.allocator)
}

@(private)
mse_recv :: proc(s: ^Peer_Stream, state: rawptr, data: []byte) -> (int, Error) {
	n, err := mse.stream_recv((^mse.Stream)(state), mse_io(s), data)
	return n, mse_to_peer_error(err, s.allocator)
}

@(private)
mse_close :: proc(state: rawptr, allocator: mem.Allocator) {
	mse.stream_destroy((^mse.Stream)(state), allocator)
}

@(private)
mse_io :: proc(s: ^Peer_Stream) -> mse.Io {
	return mse.Io{user = rawptr(s), write = mse_io_write, read = mse_io_read}
}

@(private)
mse_io_write :: proc(user: rawptr, data: []byte) -> (int, mse.Error) {
	s := (^Peer_Stream)(user)
	n, err := stream_send_raw(s, data)
	return n, peer_to_mse_error(err, s.allocator)
}

@(private)
mse_io_read :: proc(user: rawptr, data: []byte) -> (int, mse.Error) {
	s := (^Peer_Stream)(user)
	n, err := stream_recv_raw(s, data)
	return n, peer_to_mse_error(err, s.allocator)
}

@(private)
peer_to_mse_error :: proc(err: Error, allocator: mem.Allocator) -> mse.Error {
	if err.kind == .None {
		return {}
	}
	kind: mse.Error_Kind
	switch err.kind {
	case .Timeout:
		kind = .Timeout
	case .Protocol:
		kind = .Protocol
	case .Invalid:
		kind = .Invalid
	case .None, .Not_Implemented, .Connect, .IO, .Cancelled:
		kind = .IO
	}
	out := mse.Error{kind = kind, message = strings.clone(error_string(err), allocator)}
	if err.message != "" {
		delete(err.message, allocator)
	}
	return out
}

@(private)
mse_to_peer_error :: proc(err: mse.Error, allocator: mem.Allocator) -> Error {
	if err.kind == .None {
		return {}
	}
	kind: Error_Kind
	switch err.kind {
	case .Timeout:
		kind = .Timeout
	case .Protocol:
		kind = .Protocol
	case .Invalid:
		kind = .Invalid
	case .None, .Crypto, .IO:
		kind = .IO
	}
	out := peer_fail(kind, mse.error_string(err), allocator)
	if err.message != "" {
		delete(err.message, allocator)
	}
	return out
}

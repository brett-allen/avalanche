/*
	µTP adapter — the only place package peer and package utp meet.

	Package utp is standalone (it cannot import peer without a cycle), so this
	file owns the translation between the two error types and installs the
	backend that transport.odin's dial_stream reaches for before TCP.
*/
package peer

import "base:runtime"
import "core:mem"
import "core:net"
import "core:time"
import "avalanche:peer/utp"

@(init)
utp_backend_init :: proc "contextless" () {
	context = runtime.default_context()
	register_utp_backend(
		Utp_Backend{
			listen = utp_listen,
			dial = utp_dial,
			accept = utp_accept,
			send = utp_send,
			recv = utp_recv,
			set_timeout = utp_set_timeout,
			shutdown = utp_shutdown,
			close = utp_close,
		},
	)
}

@(private)
utp_listen :: proc(port: u16, allocator: mem.Allocator) -> Error {
	return utp_error(utp.listen(port, allocator), allocator)
}

@(private)
utp_dial :: proc(
	ep: net.Endpoint,
	timeout: time.Duration,
	allocator: mem.Allocator,
) -> (
	impl: rawptr,
	err: Error,
) {
	s, derr := utp.dial(ep, timeout, allocator)
	if derr.kind != .None {
		return nil, utp_error(derr, allocator)
	}
	return rawptr(s), {}
}

@(private)
utp_accept :: proc(
	timeout: time.Duration,
	allocator: mem.Allocator,
) -> (
	impl: rawptr,
	remote: net.Endpoint,
	err: Error,
) {
	s, ep, aerr := utp.accept(timeout, allocator)
	if aerr.kind != .None {
		return nil, {}, utp_error(aerr, allocator)
	}
	return rawptr(s), ep, {}
}

@(private)
utp_send :: proc(impl: rawptr, data: []byte) -> (n: int, err: Error) {
	s := cast(^utp.Stream)impl
	sent, serr := utp.stream_send(s, data)
	return sent, utp_stream_error(s, serr)
}

@(private)
utp_recv :: proc(impl: rawptr, data: []byte) -> (n: int, err: Error) {
	s := cast(^utp.Stream)impl
	got, rerr := utp.stream_recv(s, data)
	return got, utp_stream_error(s, rerr)
}

@(private)
utp_set_timeout :: proc(impl: rawptr, recv_timeout, send_timeout: time.Duration) {
	utp.stream_set_timeout(cast(^utp.Stream)impl, recv_timeout, send_timeout)
}

@(private)
utp_shutdown :: proc(impl: rawptr) {
	utp.stream_shutdown(cast(^utp.Stream)impl)
}

@(private)
utp_close :: proc(impl: rawptr, allocator: mem.Allocator) {
	utp.stream_close(cast(^utp.Stream)impl)
}

@(private)
utp_error_kind :: proc(kind: utp.Error_Kind) -> Error_Kind {
	switch kind {
	case .None:
		return .None
	case .Invalid:
		return .Invalid
	case .Timeout:
		return .Timeout
	case .Refused:
		return .Connect
	case .Cancelled:
		return .Cancelled
	case .Init_Failed, .Closed, .Network:
		return .IO
	}
	return .IO
}

// utp_error consumes the µTP message and re-owns it under the caller's
// allocator, keeping the "every message is deleted by its owner" rule intact.
@(private)
utp_error :: proc(uerr: utp.Error, allocator: mem.Allocator) -> Error {
	if uerr.kind == .None {
		return {}
	}
	defer utp.error_delete(uerr, allocator)
	return peer_fail(utp_error_kind(uerr.kind), utp.error_string(uerr), allocator)
}

// utp_stream_error is the same translation for the hooks that take no
// allocator; the µTP side allocated with the stream's own allocator.
@(private)
utp_stream_error :: proc(s: ^utp.Stream, uerr: utp.Error) -> Error {
	if uerr.kind == .None {
		return {}
	}
	defer utp.error_delete(uerr, utp.stream_allocator(s))
	return peer_fail(utp_error_kind(uerr.kind), utp.error_string(uerr), context.allocator)
}

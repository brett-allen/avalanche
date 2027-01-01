/*
	µTP (BEP 29) — the BitTorrent UDP transport.

	This package is standalone on purpose: package peer imports it, so nothing
	here may import avalanche:peer. Errors use the local Error type and the
	adapter in daemon/src/peer/transport_utp.odin translates them into peer.Error.

	Scope: outbound streams over a private ephemeral UDP port, reliable in-order
	delivery, and the BEP 29 framing. Congestion control is a fixed window, not
	LEDBAT. See socket.odin for the port limitation and stream.odin for the
	window.
*/
package utp

import "core:strings"
import "core:time"

VERSION     :: 1
HEADER_SIZE :: 20

// MAX_PAYLOAD keeps a data packet inside a 1500 byte path MTU with room for the
// µTP, UDP and IPv4 headers. BEP 29 leaves packet sizing to the implementation.
MAX_PAYLOAD :: 1400

RECV_WINDOW         :: 512 * 1024
SEND_WINDOW_PACKETS :: 32
REORDER_LIMIT       :: 256
INCOMING_LIMIT      :: 32

// CONNECT_TIMEOUT caps the SYN handshake regardless of the caller's timeout so
// the peer layer's TCP fallback is not held up by a peer that speaks no µTP.
CONNECT_TIMEOUT :: 800 * time.Millisecond

DEFAULT_TIMEOUT :: 30 * time.Second

RTO_INITIAL     :: 1 * time.Second
RTO_MAX         :: 8 * time.Second
MAX_RETRANSMITS :: 6

POLL_INTERVAL :: 2 * time.Millisecond
READ_TIMEOUT  :: 100 * time.Millisecond

Error_Kind :: enum {
	None,
	Init_Failed,
	Invalid,
	Timeout,
	Refused,
	Closed,
	Cancelled,
	Network,
}

Error :: struct {
	kind:    Error_Kind,
	message: string,
}

error_string :: proc(err: Error) -> string {
	switch err.kind {
	case .None:
		return "ok"
	case .Init_Failed:
		return err.message if err.message != "" else "utp: init failed"
	case .Invalid:
		return err.message if err.message != "" else "utp: invalid"
	case .Timeout:
		return err.message if err.message != "" else "utp: timed out"
	case .Refused:
		return err.message if err.message != "" else "utp: connection refused"
	case .Closed:
		return err.message if err.message != "" else "utp: stream closed"
	case .Cancelled:
		return err.message if err.message != "" else "utp: cancelled"
	case .Network:
		return err.message if err.message != "" else "utp: network error"
	}
	return "utp: unknown error"
}

// error_delete releases a message with the allocator that produced it; stream
// errors carry the stream's allocator, see stream_allocator.
error_delete :: proc(err: Error, allocator := context.allocator) {
	if err.message != "" {
		delete(err.message, allocator)
	}
}

@(private)
utp_fail :: proc(kind: Error_Kind, msg: string, allocator := context.allocator) -> Error {
	return Error{kind = kind, message = strings.clone(msg, allocator)}
}

@(private)
clock_epoch: time.Tick

@(private, init)
clock_init :: proc "contextless" () {
	clock_epoch = time.tick_now()
}

// now_micros is the BEP 29 timestamp source: a monotonic microsecond counter
// truncated to 32 bits, which is all peers need for their delay samples.
@(private)
now_micros :: proc() -> u32 {
	return u32(i64(time.tick_since(clock_epoch)) / 1000)
}

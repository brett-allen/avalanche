/*
	The negotiated stream. Owns the two RC4 directions plus the bytes the key
	exchange read past its own end.
*/
package mse

import "core:mem"

Method :: enum {
	Plaintext,
	Rc4,
}

/*
	readahead holds already-decrypted payload the handshake pulled off the wire
	with the last exchange message — the BitTorrent handshake usually arrives in
	the same segment. recv must serve it before touching the socket again.
*/
Stream :: struct {
	method:    Method,
	send_rc4:  Rc4,
	recv_rc4:  Rc4,
	readahead: [dynamic]byte,
	scratch:   [dynamic]byte,
	allocator: mem.Allocator,
}

method_string :: proc(m: Method) -> string {
	switch m {
	case .Plaintext:
		return "plaintext"
	case .Rc4:
		return "rc4"
	}
	return "?"
}

stream_method :: proc(s: ^Stream) -> Method {
	return s.method if s != nil else .Plaintext
}

stream_destroy :: proc(s: ^Stream, allocator := context.allocator) {
	if s == nil {
		return
	}
	delete(s.readahead)
	delete(s.scratch)
	s^ = {}
	free(s, allocator)
}

stream_send :: proc(s: ^Stream, io: Io, data: []byte) -> (n: int, err: Error) {
	if s == nil || io.write == nil {
		return 0, mse_fail(.Invalid, "mse: nil stream", context.allocator)
	}
	if len(data) == 0 {
		return 0, {}
	}
	if s.method == .Plaintext {
		return io.write(io.user, data)
	}
	// The keystream advances with every byte we commit, so a short write would
	// desynchronise the peer: encrypt once, then insist on the whole buffer.
	resize(&s.scratch, len(data))
	copy(s.scratch[:], data)
	rc4_xor(&s.send_rc4, s.scratch[:])
	if werr := io_write_all(io, s.scratch[:], s.allocator); werr.kind != .None {
		return 0, werr
	}
	return len(data), {}
}

stream_recv :: proc(s: ^Stream, io: Io, data: []byte) -> (n: int, err: Error) {
	if s == nil || io.read == nil {
		return 0, mse_fail(.Invalid, "mse: nil stream", context.allocator)
	}
	if len(data) == 0 {
		return 0, {}
	}
	if len(s.readahead) > 0 {
		n = min(len(s.readahead), len(data))
		copy(data[:n], s.readahead[:n])
		left := len(s.readahead) - n
		if left > 0 {
			copy(s.readahead[:left], s.readahead[n:])
		}
		resize(&s.readahead, left)
		return n, {}
	}
	n, err = io.read(io.user, data)
	if err.kind != .None || n <= 0 {
		return n, err
	}
	if s.method == .Rc4 {
		rc4_xor(&s.recv_rc4, data[:n])
	}
	return n, {}
}

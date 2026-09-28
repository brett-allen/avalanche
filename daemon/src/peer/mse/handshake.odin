/*
	The MSE key exchange.

	A -> B: Ya ‖ PadA
	B -> A: Yb ‖ PadB
	A -> B: HASH('req1', S) ‖ HASH('req2', SKEY) xor HASH('req3', S)
	        ‖ ENCRYPT(VC ‖ crypto_provide ‖ len(PadC) ‖ PadC ‖ len(IA) ‖ IA)
	B -> A: ENCRYPT(VC ‖ crypto_select ‖ len(padD) ‖ padD) ‖ ENCRYPT2(payload)
*/
package mse

import "core:bytes"
import "core:crypto"
import "core:log"
import "core:mem"

// A plaintext peer opens with the BEP 3 handshake instead of Ya.
PLAIN_PREFIX :: "\x13BitTorrent protocol"

@(private)
CRYPTO_PROVIDE :: CRYPTO_RC4 | CRYPTO_PLAINTEXT

@(private)
READ_CHUNK :: 1024

@(private)
SELECT_SIZE :: VC_SIZE + 4 + 2 // VC ‖ crypto_select ‖ len(padD)

handshake_initiator :: proc(
	io: Io,
	info_hash: [20]u8,
	allocator := context.allocator,
) -> (
	stream: ^Stream,
	err: Error,
) {
	info_hash := info_hash

	kp: Dh_Keypair
	kp, err = dh_generate(allocator)
	if err.kind != .None {
		return nil, err
	}

	if werr := send_key_and_pad(io, kp.public, allocator); werr.kind != .None {
		return nil, werr
	}

	buf := make([dynamic]byte, 0, READ_CHUNK, allocator)
	defer delete(buf)

	// Yb comes first; PadB follows it and is skipped by the resync below.
	if ferr := buf_fill(io, &buf, KEY_SIZE, allocator); ferr.kind != .None {
		return nil, ferr
	}
	yb: [KEY_SIZE]u8
	copy(yb[:], buf[:KEY_SIZE])

	secret: [KEY_SIZE]u8
	secret, err = dh_shared_secret(kp, yb, allocator)
	if err.kind != .None {
		return nil, err
	}
	send_rc4, recv_rc4 := rc4_contexts(secret, info_hash, true)

	if werr := send_request(io, secret, info_hash, &send_rc4, allocator); werr.kind != .None {
		return nil, werr
	}

	vc := rc4_peek_vc(recv_rc4)
	start: int
	start, err = scan_for(io, &buf, vc[:], KEY_SIZE, allocator)
	if err.kind != .None {
		return nil, err
	}

	head := start + SELECT_SIZE
	if ferr := buf_fill(io, &buf, head, allocator); ferr.kind != .None {
		return nil, ferr
	}
	rc4_xor(&recv_rc4, buf[start:head])

	selected := u32_be(buf[start + VC_SIZE:])
	pad_d := int(u16_be(buf[start + VC_SIZE + 4:]))
	if pad_d > MAX_PAD {
		return nil, mse_fail(.Protocol, "mse: padD too long", allocator)
	}
	body := head + pad_d
	if ferr := buf_fill(io, &buf, body, allocator); ferr.kind != .None {
		return nil, ferr
	}
	if pad_d > 0 {
		rc4_xor(&recv_rc4, buf[head:body])
	}

	method: Method
	method, err = pick_method(selected)
	if err.kind != .None {
		return nil, err
	}
	log.debugf("mse: outbound exchange complete, %s selected", method_string(method))

	stream = stream_new(method, send_rc4, recv_rc4, allocator)
	stream_absorb(stream, buf[body:])
	return stream, {}
}

/*
	handshake_responder returns a nil stream and no error when the peer spoke
	plaintext BitTorrent; plaintext then holds the bytes already consumed and is
	owned by the caller.
*/
handshake_responder :: proc(
	io: Io,
	info_hash: [20]u8,
	allocator := context.allocator,
) -> (
	stream: ^Stream,
	plaintext: []byte,
	err: Error,
) {
	info_hash := info_hash

	buf := make([dynamic]byte, 0, READ_CHUNK, allocator)
	defer delete(buf)

	if ferr := buf_fill(io, &buf, len(PLAIN_PREFIX), allocator); ferr.kind != .None {
		return nil, nil, ferr
	}
	if string(buf[:len(PLAIN_PREFIX)]) == PLAIN_PREFIX {
		consumed := make([]byte, len(buf), allocator)
		copy(consumed, buf[:])
		log.debug("mse: inbound peer is plaintext, handing bytes back")
		return nil, consumed, {}
	}

	if ferr := buf_fill(io, &buf, KEY_SIZE, allocator); ferr.kind != .None {
		return nil, nil, ferr
	}
	ya: [KEY_SIZE]u8
	copy(ya[:], buf[:KEY_SIZE])

	kp: Dh_Keypair
	kp, err = dh_generate(allocator)
	if err.kind != .None {
		return nil, nil, err
	}
	if werr := send_key_and_pad(io, kp.public, allocator); werr.kind != .None {
		return nil, nil, werr
	}

	secret: [KEY_SIZE]u8
	secret, err = dh_shared_secret(kp, ya, allocator)
	if err.kind != .None {
		return nil, nil, err
	}

	req1 := sha1_tagged(TAG_REQ1, secret[:])
	start: int
	start, err = scan_for(io, &buf, req1[:], KEY_SIZE, allocator)
	if err.kind != .None {
		return nil, nil, err
	}

	skey_at := start + 20
	if ferr := buf_fill(io, &buf, skey_at + 20, allocator); ferr.kind != .None {
		return nil, nil, ferr
	}
	claimed: [20]u8
	copy(claimed[:], buf[skey_at:skey_at + 20])
	if xor_digest(claimed, sha1_tagged(TAG_REQ3, secret[:])) != sha1_tagged(TAG_REQ2, info_hash[:]) {
		return nil, nil, mse_fail(.Protocol, "mse: peer asked for another torrent", allocator)
	}

	send_rc4, recv_rc4 := rc4_contexts(secret, info_hash, false)

	enc := skey_at + 20
	head := enc + VC_SIZE + 4 + 2 // VC ‖ crypto_provide ‖ len(PadC)
	if ferr := buf_fill(io, &buf, head, allocator); ferr.kind != .None {
		return nil, nil, ferr
	}
	rc4_xor(&recv_rc4, buf[enc:head])
	for b in buf[enc:enc + VC_SIZE] {
		if b != 0 {
			return nil, nil, mse_fail(.Protocol, "mse: bad verification constant", allocator)
		}
	}

	provide := u32_be(buf[enc + VC_SIZE:])
	pad_c := int(u16_be(buf[enc + VC_SIZE + 4:]))
	if pad_c > MAX_PAD {
		return nil, nil, mse_fail(.Protocol, "mse: padC too long", allocator)
	}

	ia_len_at := head + pad_c
	if ferr := buf_fill(io, &buf, ia_len_at + 2, allocator); ferr.kind != .None {
		return nil, nil, ferr
	}
	rc4_xor(&recv_rc4, buf[head:ia_len_at + 2])
	ia_len := int(u16_be(buf[ia_len_at:]))

	ia_end := ia_len_at + 2 + ia_len
	if ferr := buf_fill(io, &buf, ia_end, allocator); ferr.kind != .None {
		return nil, nil, ferr
	}
	if ia_len > 0 {
		rc4_xor(&recv_rc4, buf[ia_len_at + 2:ia_end])
	}

	method: Method
	method, err = pick_method(provide)
	if err.kind != .None {
		return nil, nil, err
	}
	reply: [SELECT_SIZE]u8
	put_u32_be(reply[VC_SIZE:], CRYPTO_RC4 if method == .Rc4 else CRYPTO_PLAINTEXT)
	put_u16_be(reply[VC_SIZE + 4:], 0)
	rc4_xor(&send_rc4, reply[:])
	if werr := io_write_all(io, reply[:], allocator); werr.kind != .None {
		return nil, nil, werr
	}
	log.debugf("mse: inbound exchange complete, %s selected", method_string(method))

	stream = stream_new(method, send_rc4, recv_rc4, allocator)
	if ia_len > 0 {
		append(&stream.readahead, ..buf[ia_len_at + 2:ia_end])
	}
	stream_absorb(stream, buf[ia_end:])
	return stream, nil, {}
}

@(private)
stream_new :: proc(method: Method, send_rc4, recv_rc4: Rc4, allocator: mem.Allocator) -> ^Stream {
	s := new(Stream, allocator)
	s.method = method
	s.send_rc4 = send_rc4
	s.recv_rc4 = recv_rc4
	s.allocator = allocator
	s.readahead.allocator = allocator
	s.scratch.allocator = allocator
	return s
}

// stream_absorb takes the payload bytes the exchange over-read and parks them
// decrypted in the read-ahead buffer.
@(private)
stream_absorb :: proc(s: ^Stream, leftover: []byte) {
	if len(leftover) == 0 {
		return
	}
	if s.method == .Rc4 {
		rc4_xor(&s.recv_rc4, leftover)
	}
	append(&s.readahead, ..leftover)
}

@(private)
pick_method :: proc(mask: u32, allocator := context.allocator) -> (method: Method, err: Error) {
	switch {
	case mask & CRYPTO_RC4 != 0:
		return .Rc4, {}
	case mask & CRYPTO_PLAINTEXT != 0:
		return .Plaintext, {}
	}
	return .Plaintext, mse_fail(.Protocol, "mse: no shared crypto method", allocator)
}

@(private)
rc4_contexts :: proc(secret: [KEY_SIZE]u8, skey: [20]u8, initiator: bool) -> (send_rc4, recv_rc4: Rc4) {
	secret, skey := secret, skey
	key_a := sha1_tagged(TAG_KEY_A, secret[:], skey[:])
	key_b := sha1_tagged(TAG_KEY_B, secret[:], skey[:])
	if initiator {
		rc4_init(&send_rc4, key_a[:])
		rc4_init(&recv_rc4, key_b[:])
	} else {
		rc4_init(&send_rc4, key_b[:])
		rc4_init(&recv_rc4, key_a[:])
	}
	// BEP 8 discards the first 1024 bytes of each keystream.
	rc4_discard(&send_rc4, RC4_DISCARD)
	rc4_discard(&recv_rc4, RC4_DISCARD)
	return
}

@(private)
send_key_and_pad :: proc(io: Io, public: [KEY_SIZE]u8, allocator: mem.Allocator) -> Error {
	public := public
	pad: [MAX_PAD]u8
	pad_len := random_pad(pad[:])
	out := make([]byte, KEY_SIZE + pad_len, allocator)
	defer delete(out, allocator)
	copy(out[:KEY_SIZE], public[:])
	copy(out[KEY_SIZE:], pad[:pad_len])
	return io_write_all(io, out, allocator)
}

@(private)
send_request :: proc(
	io: Io,
	secret: [KEY_SIZE]u8,
	info_hash: [20]u8,
	send_rc4: ^Rc4,
	allocator: mem.Allocator,
) -> Error {
	secret, info_hash := secret, info_hash
	pad: [MAX_PAD]u8
	pad_len := random_pad(pad[:])

	// IA stays empty: the BitTorrent handshake goes out through stream_send.
	msg := make([]byte, 40 + VC_SIZE + 4 + 2 + pad_len + 2, allocator)
	defer delete(msg, allocator)

	req1 := sha1_tagged(TAG_REQ1, secret[:])
	obfuscated := xor_digest(sha1_tagged(TAG_REQ2, info_hash[:]), sha1_tagged(TAG_REQ3, secret[:]))
	copy(msg[:20], req1[:])
	copy(msg[20:40], obfuscated[:])

	body := msg[40:]
	put_u32_be(body[VC_SIZE:], CRYPTO_PROVIDE)
	put_u16_be(body[VC_SIZE + 4:], u16(pad_len))
	copy(body[VC_SIZE + 6:], pad[:pad_len])
	put_u16_be(body[VC_SIZE + 6 + pad_len:], 0)
	rc4_xor(send_rc4, body)

	return io_write_all(io, msg, allocator)
}

@(private)
random_pad :: proc(dst: []byte) -> int {
	pick: [2]u8
	crypto.rand_bytes(pick[:])
	n := int(u16_be(pick[:])) % (len(dst) + 1)
	if n > 0 {
		crypto.rand_bytes(dst[:n])
	}
	return n
}

/*
	Neither side is told how long the other's pad is, so the receiver hunts the
	byte stream for a marker it can compute itself. The pad is capped at MAX_PAD
	by the spec, so refuse to buffer past that rather than scanning forever.
*/
@(private)
scan_for :: proc(
	io: Io,
	buf: ^[dynamic]byte,
	needle: []byte,
	from: int,
	allocator: mem.Allocator,
) -> (
	index: int,
	err: Error,
) {
	limit := from + MAX_PAD + len(needle)
	next := from
	for {
		for len(buf) - next >= len(needle) {
			if bytes.equal(buf[next:next + len(needle)], needle) {
				return next, {}
			}
			next += 1
		}
		if len(buf) >= limit {
			return 0, mse_fail(.Protocol, "mse: resynchronisation failed", allocator)
		}
		if rerr := buf_read_more(io, buf, allocator); rerr.kind != .None {
			return 0, rerr
		}
	}
}

@(private)
buf_fill :: proc(io: Io, buf: ^[dynamic]byte, want: int, allocator: mem.Allocator) -> Error {
	for len(buf) < want {
		if rerr := buf_read_more(io, buf, allocator); rerr.kind != .None {
			return rerr
		}
	}
	return {}
}

@(private)
buf_read_more :: proc(io: Io, buf: ^[dynamic]byte, allocator: mem.Allocator) -> Error {
	if io.read == nil {
		return mse_fail(.Invalid, "mse: no read callback", allocator)
	}
	have := len(buf)
	resize(buf, have + READ_CHUNK)
	n, err := io.read(io.user, buf[have:])
	if err.kind != .None {
		resize(buf, have)
		return err
	}
	if n <= 0 {
		resize(buf, have)
		return mse_fail(.Protocol, "mse: peer closed during key exchange", allocator)
	}
	resize(buf, have + n)
	return {}
}

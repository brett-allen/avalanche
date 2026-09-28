/*
	Message Stream Encryption / Protocol Encryption (MSE/PE).

	Diffie-Hellman over the 768-bit MODP group followed by RC4, the obfuscation
	scheme every mainstream client speaks. This package is deliberately
	standalone — package peer imports it, so importing peer back would be a
	cycle. All byte movement goes through the Io callbacks the caller supplies.
*/
package mse

import "core:strings"

KEY_SIZE     :: 96 // Ya / Yb / S are 96 bytes big-endian, zero padded
PRIVATE_SIZE :: 20 // Xa / Xb are 160 random bits
MAX_PAD      :: 512
VC_SIZE      :: 8
RC4_DISCARD  :: 1024

CRYPTO_PLAINTEXT :: u32(0x01)
CRYPTO_RC4       :: u32(0x02)

Error_Kind :: enum {
	None,
	Invalid,
	Protocol,
	Crypto,
	Timeout,
	IO,
}

Error :: struct {
	kind:    Error_Kind,
	message: string,
}

error_string :: proc(err: Error) -> string {
	switch err.kind {
	case .None:
		return "ok"
	case .Invalid:
		return err.message if err.message != "" else "mse: invalid argument"
	case .Protocol:
		return err.message if err.message != "" else "mse: protocol error"
	case .Crypto:
		return err.message if err.message != "" else "mse: crypto failure"
	case .Timeout:
		return err.message if err.message != "" else "mse: timed out"
	case .IO:
		return err.message if err.message != "" else "mse: i/o error"
	}
	return "mse: unknown error"
}

@(private)
mse_fail :: proc(kind: Error_Kind, msg: string, allocator := context.allocator) -> Error {
	return Error{kind = kind, message = strings.clone(msg, allocator)}
}

/*
	Io is the caller's raw, unencrypted byte pipe. read follows recv semantics:
	it may return fewer bytes than asked for, and zero means the peer hung up.
*/
Io :: struct {
	user:  rawptr,
	write: proc(user: rawptr, data: []byte) -> (int, Error),
	read:  proc(user: rawptr, data: []byte) -> (int, Error),
}

@(private)
io_write_all :: proc(io: Io, data: []byte, allocator := context.allocator) -> Error {
	if io.write == nil {
		return mse_fail(.Invalid, "mse: no write callback", allocator)
	}
	sent := 0
	for sent < len(data) {
		n, err := io.write(io.user, data[sent:])
		if err.kind != .None {
			return err
		}
		if n == 0 {
			return mse_fail(.IO, "mse: peer closed while writing", allocator)
		}
		sent += n
	}
	return {}
}

@(private)
u16_be :: proc(data: []byte) -> u16 {
	return u16(data[0]) << 8 | u16(data[1])
}

@(private)
put_u16_be :: proc(dst: []byte, v: u16) {
	dst[0] = u8(v >> 8)
	dst[1] = u8(v)
}

@(private)
put_u32_be :: proc(dst: []byte, v: u32) {
	dst[0] = u8(v >> 24)
	dst[1] = u8(v >> 16)
	dst[2] = u8(v >> 8)
	dst[3] = u8(v)
}

@(private)
u32_be :: proc(data: []byte) -> u32 {
	return u32(data[0]) << 24 | u32(data[1]) << 16 | u32(data[2]) << 8 | u32(data[3])
}

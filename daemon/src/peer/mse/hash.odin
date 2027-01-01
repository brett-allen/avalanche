/*
	The SHA-1 constructions MSE builds its keys and markers from.
*/
package mse

import "core:crypto/hash"

@(private)
TAG_REQ1 :: "req1"
@(private)
TAG_REQ2 :: "req2"
@(private)
TAG_REQ3 :: "req3"
@(private)
TAG_KEY_A :: "keyA"
@(private)
TAG_KEY_B :: "keyB"

// sha1_tagged hashes tag ‖ parts. The longest MSE input is 'keyA' ‖ S ‖ SKEY.
@(private)
sha1_tagged :: proc(tag: string, parts: ..[]byte) -> (digest: [20]u8) {
	scratch: [4 + KEY_SIZE + 20]u8
	n := copy(scratch[:], transmute([]byte)tag)
	for part in parts {
		n += copy(scratch[n:], part)
	}
	hash.hash(.Insecure_SHA1, scratch[:n], digest[:])
	return
}

@(private)
xor_digest :: proc(a, b: [20]u8) -> (out: [20]u8) {
	for i in 0 ..< 20 {
		out[i] = a[i] ~ b[i]
	}
	return
}

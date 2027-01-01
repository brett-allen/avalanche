/*
	RC4, because BEP 8 specifies it. core:crypto does not ship it and should
	not; nothing outside MSE may use this.
*/
package mse

Rc4 :: struct {
	s:    [256]u8,
	i, j: u8,
}

rc4_init :: proc(ctx: ^Rc4, key: []byte) {
	for i in 0 ..< 256 {
		ctx.s[i] = u8(i)
	}
	j: u8
	for i in 0 ..< 256 {
		j += ctx.s[i] + key[i % len(key)]
		si := ctx.s[i]
		ctx.s[i] = ctx.s[j]
		ctx.s[j] = si
	}
	ctx.i = 0
	ctx.j = 0
}

// rc4_xor transforms data in place; encryption and decryption are the same op.
rc4_xor :: proc(ctx: ^Rc4, data: []byte) {
	for n in 0 ..< len(data) {
		ctx.i += 1
		si := ctx.s[ctx.i]
		ctx.j += si
		sj := ctx.s[ctx.j]
		ctx.s[ctx.i] = sj
		ctx.s[ctx.j] = si
		data[n] ~= ctx.s[si + sj]
	}
}

rc4_discard :: proc(ctx: ^Rc4, count: int) {
	scratch: [256]u8
	left := count
	for left > 0 {
		chunk := min(left, len(scratch))
		rc4_xor(ctx, scratch[:chunk])
		left -= chunk
	}
}

// rc4_peek_vc returns ENCRYPT(VC) without advancing ctx; VC is eight zero
// bytes, so the ciphertext is just the next eight keystream bytes.
@(private)
rc4_peek_vc :: proc(ctx: Rc4) -> (vc: [VC_SIZE]u8) {
	probe := ctx
	rc4_xor(&probe, vc[:])
	return
}

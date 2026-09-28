/*
	Diffie-Hellman over the MSE 768-bit MODP group (G = 2).
*/
package mse

import "core:crypto"
import "core:math/big"
import "core:mem"

@(private)
DH_PRIME_HEX :: "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563"

@(private)
DH_GENERATOR :: 2

Dh_Keypair :: struct {
	private: [PRIVATE_SIZE]u8,
	public:  [KEY_SIZE]u8,
}

dh_generate :: proc(allocator := context.allocator) -> (kp: Dh_Keypair, err: Error) {
	crypto.rand_bytes(kp.private[:])
	generator := [1]u8{DH_GENERATOR}
	if perr := dh_powmod(kp.public[:], generator[:], kp.private[:], allocator); perr.kind != .None {
		return {}, perr
	}
	return kp, {}
}

dh_shared_secret :: proc(
	kp: Dh_Keypair,
	peer_public: [KEY_SIZE]u8,
	allocator := context.allocator,
) -> (
	secret: [KEY_SIZE]u8,
	err: Error,
) {
	kp := kp
	peer_public := peer_public
	if perr := dh_powmod(secret[:], peer_public[:], kp.private[:], allocator); perr.kind != .None {
		return {}, perr
	}
	return secret, {}
}

@(private)
dh_powmod :: proc(out: []byte, base, exponent: []byte, allocator := context.allocator) -> Error {
	mem.zero_slice(out)
	if berr := dh_powmod_big(out, base, exponent, allocator); berr != .Okay {
		return mse_fail(.Crypto, "mse: modular exponentiation failed", allocator)
	}
	return {}
}

/*
	core:math/big has no powmod, so this is square-and-multiply over the 160-bit
	exponent. int_to_bytes_big right-aligns into out, which is pre-zeroed, which
	is exactly the zero-padded 96-byte encoding MSE wants.
*/
@(private)
dh_powmod_big :: proc(out: []byte, base, exponent: []byte, allocator: mem.Allocator) -> big.Error {
	context.allocator = allocator

	prime, b, acc := &big.Int{}, &big.Int{}, &big.Int{}
	defer big.destroy(prime, b, acc)

	big.atoi(prime, DH_PRIME_HEX, 16) or_return
	big.int_from_bytes_big(b, base) or_return
	big.int_mod(b, b, prime) or_return
	big.int_one(acc) or_return

	for octet in exponent {
		for bit := 7; bit >= 0; bit -= 1 {
			big.int_sqrmod(acc, acc, prime) or_return
			if (octet >> uint(bit)) & 1 == 1 {
				big.int_mulmod(acc, acc, b, prime) or_return
			}
		}
	}
	return big.int_to_bytes_big(acc, out)
}

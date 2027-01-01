package metainfo

import "core:fmt"
import "core:testing"

@(test)
magnet_info_hash_hex_and_base32 :: proc(t: ^testing.T) {
	want: Info_Hash
	for &b, i in want {
		b = u8(i)
	}
	good := [?]string {
		"magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213",
		"magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT",
	}
	for uri in good {
		m, err := parse_magnet(uri)
		testing.expect_value(t, err.kind, Error_Kind.None)
		testing.expect_value(t, m.info_hash, want)
		magnet_destroy(&m)
	}
	bad := [?]string {
		"magnet:?xt=urn:btih:zz0102030405060708090a0b0c0d0e0f10111213",
		"magnet:?xt=urn:btih:1AAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT",
	}
	for uri in bad {
		_, err := parse_magnet(uri)
		testing.expectf(t, err.kind != .None, "accepted %s", uri)
	}
}

@(test)
unsafe_names_are_refused :: proc(t: ^testing.T) {
	PIECES :: "12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaa"

	single :: proc(name: string) -> Error {
		data := fmt.tprintf("d6:lengthi4e4:name%d:%s%se", len(name), name, PIECES)
		info, _, err := parse_info(transmute([]byte)data)
		info_destroy(&info)
		return err
	}
	// path is the bencoded list of parts.
	multi :: proc(path: string) -> Error {
		data := fmt.tprintf("d5:filesld6:lengthi4e4:path%see4:name3:dir%se", path, PIECES)
		info, _, err := parse_info(transmute([]byte)data)
		info_destroy(&info)
		return err
	}

	for name in ([?]string{"hello.txt", "..hidden", "a..b", ".config"}) {
		testing.expectf(t, single(name).kind == .None, "refused %q", name)
	}
	for name in ([?]string{"..", ".", "../escape.txt", "/etc/x", "a/b", "a\x00b"}) {
		testing.expectf(t, single(name).kind == .Invalid, "accepted %q", name)
	}

	testing.expect_value(t, multi("l3:sub5:a.txte").kind, Error_Kind.None)
	for path in ([?]string{"l2:..5:a.txte", "l3:sub2:..e", "l4:../xe", "l2:/xe", "l0:e", "li1ee", "le"}) {
		testing.expectf(t, multi(path).kind == .Invalid, "accepted %q", path)
	}
}

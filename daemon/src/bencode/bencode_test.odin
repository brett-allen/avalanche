package bencode

import "core:strings"
import "core:testing"

@(test)
string_length_overflow_is_an_error :: proc(t: ^testing.T) {
	inputs := [?]string {
		"9223372036854775807:x", // largest int: offset + length would overflow
		"9223372036854775808:x", // one past it
		"99999999999999999999999999:x",
	}
	for length in inputs {
		data := strings.concatenate({"d1:y", length, "e"}, context.temp_allocator)
		_, err := parse(transmute([]byte)data)
		testing.expectf(t, err.kind != .None, "parse accepted %s", data)
		_, raw_err := raw_top_value(transmute([]byte)data, "y")
		testing.expectf(t, raw_err.kind != .None, "raw_top_value accepted %s", data)
	}
}

@(test)
nesting_is_limited :: proc(t: ^testing.T) {
	nested :: proc(depth: int) -> []byte {
		open := strings.repeat("l", depth, context.temp_allocator)
		close := strings.repeat("e", depth, context.temp_allocator)
		return transmute([]byte)strings.concatenate({"d1:y", open, close, "e"}, context.temp_allocator)
	}

	// The outer dict is one level.
	value, err := parse(nested(MAX_DEPTH - 1))
	testing.expect_value(t, err.kind, Error_Kind.None)
	destroy(&value)

	for depth in ([?]int{MAX_DEPTH, 1_000_000}) {
		_, err = parse(nested(depth))
		testing.expect_value(t, err.kind, Error_Kind.Invalid)
	}
	_, err = raw_top_value(nested(1_000_000), "y")
	testing.expect_value(t, err.kind, Error_Kind.Invalid)
}

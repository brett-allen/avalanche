package storage

import "core:crypto/hash"
import "core:os"
import "core:path/filepath"
import "core:testing"
import "avalanche:metainfo"

@(private = "file")
temp_root :: proc(t: ^testing.T) -> string {
	root, err := os.make_directory_temp("", "avalanche-storage-*", context.temp_allocator)
	testing.expect(t, err == nil)
	return root
}

@(test)
reopening_keeps_completed_pieces :: proc(t: ^testing.T) {
	root := temp_root(t)
	defer os.remove_all(root)

	// Two files in one piece, so both file ends are inside finished data.
	payload := transmute([]byte)string("WXYZabc")
	sum: [20]u8
	hash.hash(.Insecure_SHA1, payload, sum[:])
	files := [?]metainfo.File{{path = {"one"}, length = 4}, {path = {"two"}, length = 3}}
	info := metainfo.Info{name = "dir", piece_length = 7, pieces = sum[:], files = files[:]}

	store, err := open(root, info)
	testing.expect_value(t, err.kind, Error_Kind.None)
	testing.expect_value(t, write_piece(&store, 0, payload).kind, Error_Kind.None)
	close(&store)

	store, err = open(root, info)
	testing.expect_value(t, err.kind, Error_Kind.None)
	defer close(&store)
	buf: [7]byte
	_, rerr := read_piece(&store, 0, buf[:])
	testing.expect_value(t, rerr.kind, Error_Kind.None)
	testing.expect_value(t, string(buf[:]), "WXYZabc")
}

@(test)
short_files_are_extended :: proc(t: ^testing.T) {
	root := temp_root(t)
	defer os.remove_all(root)
	path, _ := filepath.join({root, "f"}, context.temp_allocator)
	testing.expect(t, os.write_entire_file(path, "WX") == nil)

	pieces: [20]byte
	store, err := open(root, metainfo.Info{name = "f", piece_length = 4, pieces = pieces[:], length = 4})
	testing.expect_value(t, err.kind, Error_Kind.None)
	close(&store)

	data, rerr := os.read_entire_file(path, context.temp_allocator)
	testing.expect(t, rerr == nil)
	testing.expect_value(t, string(data), "WX\x00\x00")
}

@(test)
resume_state_folder_is_reserved :: proc(t: ^testing.T) {
	root := temp_root(t)
	defer os.remove_all(root)
	pieces: [20]byte
	_, err := open(root, metainfo.Info{name = ".Avalanche", piece_length = 4, pieces = pieces[:], length = 4})
	testing.expect_value(t, err.kind, Error_Kind.Invalid)
	delete(err.message)
}

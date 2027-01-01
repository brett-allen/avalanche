package api

import "base:runtime"
import "core:fmt"
import "core:net"
import "core:os"
import "core:path/filepath"
import "core:strings"
import "core:testing"
import "core:thread"
import "core:time"
import http "deps:http"
import "avalanche:session"

@(private = "file")
TEST_PORT :: 46880
@(private = "file")
JSON :: "Content-Type: application/json\r\n"

// request returns the whole response, or "" if the daemon did not answer.
@(private = "file")
request :: proc(method, path, headers, body: string, host := "127.0.0.1:46880") -> string {
	sock, derr := net.dial_tcp(net.Endpoint{net.IP4_Loopback, TEST_PORT})
	if derr != nil {
		return ""
	}
	defer net.close(sock)
	net.set_option(sock, .Receive_Timeout, 5 * time.Second)
	text := fmt.tprintf("%s %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\nContent-Length: %d\r\n%s\r\n%s",
		method, path, host, len(body), headers, body)
	net.send_tcp(sock, transmute([]byte)text)
	out := strings.builder_make(context.temp_allocator)
	for {
		buf: [1024]byte
		n, rerr := net.recv_tcp(sock, buf[:])
		if n <= 0 || rerr != nil {
			return strings.to_string(out)
		}
		strings.write_bytes(&out, buf[:n])
	}
}

@(private = "file")
expect_reply :: proc(t: ^testing.T, reply, status, body: string, loc := #caller_location) {
	ok := strings.has_prefix(reply, fmt.tprintf("HTTP/1.1 %s", status)) && strings.contains(reply, body)
	testing.expectf(t, ok, "want %s with %q, got %q", status, body, reply, loc = loc)
}

// One server for every check: the package keeps its engine in globals.
@(test)
api_requests :: proc(t: ^testing.T) {
	context.allocator = runtime.heap_allocator() // shared with the server thread
	root, _ := os.make_directory_temp("", "avalanche-api-*", context.allocator)
	defer delete(root)
	defer os.remove_all(root)

	eng := session.engine_make(46883, false)
	session.engine_set_download_dir(eng, root)
	defer session.engine_destroy(eng)
	server := thread.create_and_start_with_poly_data(eng, proc(eng: ^session.Engine) {
		listen_and_serve(eng, {port = TEST_PORT})
	})
	start := time.tick_now()
	for request("GET", "/health", "", "") == "" && time.tick_since(start) < 5 * time.Second {
		time.sleep(20 * time.Millisecond)
	}

	// Errors reach the client intact and do not take the daemon down.
	expect_reply(t, request("POST", "/api/torrents", JSON, `{"magnet":"nope"}`), "400", `{"error":"not a magnet URI"}`)
	bad, _ := filepath.join({root, "bad.torrent"}, context.allocator)
	defer delete(bad)
	testing.expect(t, os.write_entire_file(bad, "i1e") == nil)
	expect_reply(t, request("POST", "/api/torrents", JSON, fmt.tprintf(`{{"path":%q}}`, bad)), "400", `{"error":"torrent is not a dict"}`)

	// What a hostile web page can send.
	body :: `{"magnet":"nope"}`
	expect_reply(t, request("POST", "/api/torrents", "Content-Type: text/plain\r\n", body), "415", "application/json")
	expect_reply(t, request("POST", "/api/torrents", "", body), "415", "application/json")
	evil := "Origin: https://evil.example\r\n"
	expect_reply(t, request("POST", "/api/torrents", strings.concatenate({JSON, evil}, context.temp_allocator), body), "403", "origin not allowed")
	expect_reply(t, request("POST", "/api/torrents/1/stop", evil, ""), "403", "origin not allowed")
	expect_reply(t, request("DELETE", "/api/torrents/1", "Origin: null\r\n", ""), "403", "origin not allowed")
	expect_reply(t, request("GET", "/api/torrents", "", "", "evil.example:46880"), "403", "host not allowed")

	// What real clients send.
	expect_reply(t, request("GET", "/api/torrents", "", ""), "200", "[]")
	expect_reply(t, request("GET", "/health", "", "", "localhost:46880"), "200", "ok")
	expect_reply(t, request("GET", "/health", "", "", "[::1]:46880"), "200", "ok")
	expect_reply(t, request("GET", "/health", "Origin: http://127.0.0.1:46880\r\n", ""), "200", "ok")
	expect_reply(t, request("POST", "/api/torrents/1/stop", "", ""), "404", "not found")
	expect_reply(t, request("POST", "/api/torrents", "Content-Type: application/json; charset=utf-8\r\n", body), "400", "not a magnet URI")

	// Neither a request that never finishes nor an idle client may hold up shutdown.
	stuck, derr := net.dial_tcp(net.Endpoint{net.IP4_Loopback, TEST_PORT})
	testing.expect(t, derr == nil)
	half := "POST /api/torrents HTTP/1.1\r\nHost: localhost:46880\r\n" + JSON + "Content-Length: 100\r\n\r\n{"
	net.send_tcp(stuck, transmute([]byte)half)
	idle, ierr := net.dial_tcp(net.Endpoint{net.IP4_Loopback, TEST_PORT})
	testing.expect(t, ierr == nil)
	time.sleep(200 * time.Millisecond)
	http.server_shutdown(g_http)
	start = time.tick_now()
	for !thread.is_done(server) && time.tick_since(start) < 8 * time.Second {
		time.sleep(20 * time.Millisecond)
	}
	testing.expect(t, thread.is_done(server), "the server is still waiting for its clients")
	net.close(stuck)
	net.close(idle)
	if !thread.is_done(server) {
		os.exit(1) // it still uses the engine and would never join
	}
	thread.join(server)
	thread.destroy(server)
}

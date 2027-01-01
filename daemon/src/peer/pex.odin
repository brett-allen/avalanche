/*
	Peer exchange (BEP 11 / ut_pex).
*/
package peer

import "core:net"
import "core:strings"
import "core:time"
import "avalanche:bencode"

UT_PEX :: "ut_pex"

// BEP 11 says no more than once a minute; Transmission uses ~a minute too.
PEX_INTERVAL  :: 75 * time.Second
PEX_MAX_PEERS :: 50

append_pex_peers :: proc(dst: ^[dynamic]net.Endpoint, payload: []byte, allocator := context.allocator) {
	append_pex_field(dst, payload, "added", allocator)
}

// append_pex_dropped reads the peers a PEX message says have gone away.
append_pex_dropped :: proc(dst: ^[dynamic]net.Endpoint, payload: []byte, allocator := context.allocator) {
	append_pex_field(dst, payload, "dropped", allocator)
}

@(private)
append_pex_field :: proc(dst: ^[dynamic]net.Endpoint, payload: []byte, key: string, allocator := context.allocator) {
	if dst == nil || len(payload) < 2 {
		return
	}
	root, perr := bencode.parse(payload[1:], allocator)
	if perr.kind != .None {
		return
	}
	defer bencode.destroy(&root, allocator)
	dict, ok := bencode.as_dict(root)
	if !ok {
		return
	}
	field, aok := bencode.dict_string(dict, key)
	if !aok || len(field) == 0 {
		return
	}
	raw := transmute([]u8)field
	if len(raw) % 6 != 0 {
		return
	}
	for i := 0; i + 6 <= len(raw); i += 6 {
		ip := net.IP4_Address{raw[i], raw[i + 1], raw[i + 2], raw[i + 3]}
		port := int(raw[i + 4]) << 8 | int(raw[i + 5])
		if port < 1024 {
			continue
		}
		ep := net.Endpoint{address = ip, port = port}
		exists := false
		for have in dst {
			if have == ep {
				exists = true
				break
			}
		}
		if !exists {
			append(dst, ep)
		}
	}
}

/*
	encode_pex_message builds one ut_pex payload. added.f is all zeroes: we do
	not track per-peer capability flags, and BEP 11 lets the receiver treat
	unknown flags as "no information".
*/
encode_pex_message :: proc(
	peer_msg_id: u8,
	added: []net.Endpoint,
	dropped: []net.Endpoint,
	allocator := context.allocator,
) -> (
	data: []byte,
	err: Error,
) {
	root := make(bencode.Dict, allocator)
	root[strings.clone("added", allocator)] = compact_endpoints(added, allocator)
	root[strings.clone("added.f", allocator)] = pex_flags(len(added), allocator)
	root[strings.clone("dropped", allocator)] = compact_endpoints(dropped, allocator)

	value := bencode.Value(root)
	defer bencode.destroy(&value, allocator)

	encoded, eerr := bencode.encode(value, allocator)
	if eerr.kind != .None {
		return nil, peer_fail(.Invalid, bencode.error_string(eerr), allocator)
	}
	data = make([]byte, 1 + len(encoded), allocator)
	data[0] = peer_msg_id
	copy(data[1:], encoded)
	delete(encoded, allocator)
	return data, {}
}

@(private)
compact_endpoints :: proc(eps: []net.Endpoint, allocator := context.allocator) -> string {
	n := 0
	for ep in eps {
		if _, ok := ep.address.(net.IP4_Address); ok {
			n += 1
		}
	}
	buf := make([]byte, n * 6, allocator)
	off := 0
	for ep in eps {
		ip, ok := ep.address.(net.IP4_Address)
		if !ok {
			continue
		}
		buf[off] = ip[0]
		buf[off + 1] = ip[1]
		buf[off + 2] = ip[2]
		buf[off + 3] = ip[3]
		buf[off + 4] = u8(ep.port >> 8)
		buf[off + 5] = u8(ep.port)
		off += 6
	}
	return transmute(string)buf
}

@(private)
pex_flags :: proc(count: int, allocator := context.allocator) -> string {
	buf := make([]byte, count, allocator)
	return transmute(string)buf
}

harvest_pex_into :: proc(ps: ^Peer_Session, allocator := context.allocator) {
	if ps == nil || !ps.got_extended {
		return
	}
	pex_id, has := extension_id(ps.extended, UT_PEX)
	if !has {
		return
	}

	// Nudge peer to send ut_pex.
	{
		root := make(bencode.Dict, allocator)
		root[strings.clone("added", allocator)] = strings.clone("", allocator)
		value := bencode.Value(root)
		enc, eerr := bencode.encode(value, allocator)
		bencode.destroy(&value, allocator)
		if eerr.kind == .None {
			payload := make([]byte, 1 + len(enc), allocator)
			payload[0] = pex_id
			copy(payload[1:], enc)
			delete(enc, allocator)
			_ = stream_write_message(&ps.stream, Message{id = .Extended, payload = payload}, allocator)
			delete(payload, allocator)
		}
	}

	for _ in 0 ..< 24 {
		msg, merr := stream_read_message(&ps.stream, allocator)
		if merr.kind != .None {
			if merr.message != "" {
				delete(merr.message, allocator)
			}
			break
		}
		if !msg.keep_alive && msg.id == .Extended && len(msg.payload) > 0 {
			if msg.payload[0] == pex_id {
				append_pex_peers(&ps.pex, msg.payload, allocator)
			} else if msg.payload[0] == EXT_HANDSHAKE_ID {
				apply_wire_message(ps, msg, allocator)
			}
		}
		message_destroy(&msg, allocator)
		if len(ps.pex) >= 64 {
			break
		}
	}
}

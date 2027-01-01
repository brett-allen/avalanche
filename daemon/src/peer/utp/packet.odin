/*
	BEP 29 packet framing: a 20 byte big-endian header followed by an optional
	extension chain and then the payload.
*/
package utp

Packet_Type :: enum u8 {
	Data  = 0,
	Fin   = 1,
	State = 2,
	Reset = 3,
	Syn   = 4,
}

Header :: struct {
	kind:           Packet_Type,
	extension:      u8,
	connection_id:  u16,
	timestamp:      u32,
	timestamp_diff: u32,
	wnd_size:       u32,
	seq_nr:         u16,
	ack_nr:         u16,
}

@(private)
put_u16 :: proc(buf: []byte, v: u16) {
	buf[0] = u8(v >> 8)
	buf[1] = u8(v)
}

@(private)
put_u32 :: proc(buf: []byte, v: u32) {
	buf[0] = u8(v >> 24)
	buf[1] = u8(v >> 16)
	buf[2] = u8(v >> 8)
	buf[3] = u8(v)
}

@(private)
get_u16 :: proc(buf: []byte) -> u16 {
	return u16(buf[0]) << 8 | u16(buf[1])
}

@(private)
get_u32 :: proc(buf: []byte) -> u32 {
	return u32(buf[0]) << 24 | u32(buf[1]) << 16 | u32(buf[2]) << 8 | u32(buf[3])
}

@(private)
header_encode :: proc(h: Header, buf: []byte) {
	buf[0] = u8(h.kind) << 4 | VERSION
	buf[1] = h.extension
	put_u16(buf[2:], h.connection_id)
	put_u32(buf[4:], h.timestamp)
	put_u32(buf[8:], h.timestamp_diff)
	put_u32(buf[12:], h.wnd_size)
	put_u16(buf[16:], h.seq_nr)
	put_u16(buf[18:], h.ack_nr)
}

/*
	packet_decode validates the header and walks the extension chain to find the
	payload. Extension contents (selective ACK = 1, close reason = 2) are ignored
	but every link must be skipped correctly or the payload offset is wrong.
*/
@(private)
packet_decode :: proc(data: []byte) -> (h: Header, payload: []byte, ok: bool) {
	if len(data) < HEADER_SIZE {
		return {}, nil, false
	}
	if data[0] & 0x0f != VERSION {
		return {}, nil, false
	}
	h.kind = Packet_Type(data[0] >> 4)
	switch h.kind {
	case .Data, .Fin, .State, .Reset, .Syn:
	case:
		return {}, nil, false
	}
	h.extension = data[1]
	h.connection_id = get_u16(data[2:])
	h.timestamp = get_u32(data[4:])
	h.timestamp_diff = get_u32(data[8:])
	h.wnd_size = get_u32(data[12:])
	h.seq_nr = get_u16(data[16:])
	h.ack_nr = get_u16(data[18:])

	offset := HEADER_SIZE
	next := h.extension
	for next != 0 {
		if offset + 2 > len(data) {
			return {}, nil, false
		}
		following := data[offset]
		size := int(data[offset + 1])
		offset += 2 + size
		if offset > len(data) {
			return {}, nil, false
		}
		next = following
	}
	return h, data[offset:], true
}

// seq_delta is wrap-aware a - b over the 16 bit sequence space.
@(private)
seq_delta :: proc(a, b: u16) -> int {
	return int(transmute(i16)(a - b))
}

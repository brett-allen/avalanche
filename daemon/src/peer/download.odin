/*
	BEP 3 piece download over peer connections (multi-peer).
*/
package peer

import "core:log"
import "core:math/rand"
import "core:mem"
import "core:net"
import "core:strings"
import "core:sync"
import "core:thread"
import "core:time"
import "avalanche:metainfo"
import "avalanche:storage"

DOWNLOAD_TIMEOUT :: 30 * time.Second
MAX_SWARM_WORKERS :: 24
PEER_STARVE_WAIT  :: 3 * time.Second
PEER_WAIT_SLICE   :: 250 * time.Millisecond

Progress_Event :: enum {
	Peer_Try,
	Peer_Live,
	Peer_Fail,
	Piece,
}

// Peer_Offer is filled by session maintenance (tracker reannounce / DHT) and
// drained by a running swarm into its dial queue.
Peer_Offer :: struct {
	mu:      sync.Mutex,
	stopped: sync.Cond, // signalled when stop is set
	eps:     [dynamic]net.Endpoint,
	stop:    bool,
}

peer_offer_make :: proc(allocator := context.allocator) -> Peer_Offer {
	return Peer_Offer{eps = make([dynamic]net.Endpoint, 0, 64, allocator)}
}

peer_offer_destroy :: proc(o: ^Peer_Offer) {
	if o == nil {
		return
	}
	sync.lock(&o.mu)
	delete(o.eps)
	o.eps = {}
	o.stop = true
	sync.unlock(&o.mu)
}

peer_offer_add :: proc(o: ^Peer_Offer, eps: []net.Endpoint) {
	if o == nil || len(eps) == 0 {
		return
	}
	sync.lock(&o.mu)
	defer sync.unlock(&o.mu)
	if o.stop {
		return
	}
	for ep in eps {
		exists := false
		for have in o.eps {
			if have == ep {
				exists = true
				break
			}
		}
		if !exists {
			append(&o.eps, ep)
		}
	}
}

peer_offer_stop :: proc(o: ^Peer_Offer) {
	if o == nil {
		return
	}
	sync.lock(&o.mu)
	o.stop = true
	sync.cond_broadcast(&o.stopped)
	sync.unlock(&o.mu)
}

// peer_offer_wait_stop sleeps for up to `duration`, returning true as soon as
// the offer is stopped.
peer_offer_wait_stop :: proc(o: ^Peer_Offer, duration: time.Duration) -> bool {
	start := time.tick_now()
	sync.lock(&o.mu)
	defer sync.unlock(&o.mu)
	for !o.stop {
		left := duration - time.tick_since(start)
		if left <= 0 {
			return false
		}
		sync.cond_wait_with_timeout(&o.stopped, &o.mu, left)
	}
	return true
}

@(private)
peer_offer_drain :: proc(o: ^Peer_Offer, dst: ^[dynamic]net.Endpoint) {
	if o == nil || dst == nil {
		return
	}
	sync.lock(&o.mu)
	defer sync.unlock(&o.mu)
	for ep in o.eps {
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
	clear(&o.eps)
}

Active_Peer :: struct {
	endpoint:  string,
	client:    string,
	transport: string, // stream_label: "tcp", "utp", "tcp/E", "utp/E"
	down_rate: i64, // bytes/sec for this peer connection
}

Progress :: struct {
	event:        Progress_Event,
	pieces_done:  int,
	pieces_total: int,
	bytes_done:   i64,
	bytes_total:  i64,
	down_rate:    i64, // aggregate download bytes/sec across active peers
	peer:         string,
	peer_client:  string,
	peers_tried:  int,
	peers_live:   int,
	peers_failed: int,
	active:       []Active_Peer,
	files:        []metainfo.File_Progress,
	have_bits:    []byte, // wire-format bitfield snapshot (valid for callback duration)
}

Progress_Proc :: #type proc(p: Progress, user: rawptr)
Stop_Proc :: #type proc(user: rawptr) -> bool
// Stream_Proc publishes the live stream for a slot so the owner can shut it
// down; the stream lives on the worker stack, so nil means "gone".
Stream_Proc :: #type proc(user: rawptr, slot: int, stream: ^Peer_Stream)

Peer_Session :: struct {
	stream:        Peer_Stream,
	remote:        Handshake,
	extended:      Extended_Handshake,
	got_extended:  bool,
	bitfield:      Bitfield,
	peer_choking:  bool,
	am_interested: bool,
	pex:           [dynamic]net.Endpoint,
	pex_sent:      [dynamic]net.Endpoint, // last added-set we published to this peer
	pex_tick:      time.Tick,
}

@(private)
Swarm :: struct {
	mu:                sync.Mutex,
	info:              metainfo.Info,
	store:             ^storage.Store,
	local:             Handshake,
	listen_port:       u16,
	have:              Bitfield,
	claimed:           Bitfield,
	availability:      []u16, // how many connected peers advertise each piece
	peer_q:            [dynamic]net.Endpoint, // undialed peer pool (grows via PEX/DHT/offer)
	listener:          net.TCP_Socket,
	offer:             ^Peer_Offer,
	peers_tried:       int,
	peers_live:        int,
	peers_failed:      int,
	pieces_got:        int,
	on_progress:       Progress_Proc,
	progress_user:     rawptr,
	should_stop:       Stop_Proc,
	on_stream:         Stream_Proc,
	slots:             int,
	accept_slot:       int, // >=0 when an inbound accept worker is running
	active:            []Active_Peer,
	active_on:         []bool,
	active_bytes:      []i64,
	active_rate_bytes: []i64,
	active_rate_tick:  []time.Tick,
	active_rate:       []i64,
	allocator:         mem.Allocator,
}

peer_session_destroy :: proc(ps: ^Peer_Session, allocator := context.allocator) {
	if ps == nil {
		return
	}
	stream_close(&ps.stream)
	extended_destroy(&ps.extended, allocator)
	bitfield_destroy(&ps.bitfield, allocator)
	delete(ps.pex)
	delete(ps.pex_sent)
	ps^ = {}
}

connect_session :: proc(
	endpoint: net.Endpoint,
	local: Handshake,
	piece_count: int,
	listen_port: u16 = 0,
	want_metadata: bool = false,
	want_hash: [20]u8 = {},
	timeout: time.Duration = HANDSHAKE_TIMEOUT,
	prefer_utp := true,
	allocator := context.allocator,
) -> (
	ps: Peer_Session,
	metadata: []byte,
	err: Error,
) {
	stream, cerr := dial_stream(
		endpoint,
		// MSE-outbound is off for now: initiator cannot fast-detect plaintext
		// peers, so prefer_mse was closing good TCP sockets and redialing slowly.
		Dial_Options{prefer_utp = prefer_utp, prefer_mse = false, info_hash = local.info_hash, timeout = timeout},
		allocator,
	)
	if cerr.kind != .None {
		return {}, nil, cerr
	}
	ps.stream = stream
	ps.peer_choking = true
	ps.pex.allocator = allocator
	ps.pex_sent.allocator = allocator
	ps.pex_tick = time.tick_now()

	out, eerr := encode_handshake(local, allocator)
	if eerr.kind != .None {
		peer_session_destroy(&ps, allocator)
		return {}, nil, eerr
	}
	defer delete(out, allocator)

	if werr := stream_write_all(&ps.stream, out, allocator); werr.kind != .None {
		peer_session_destroy(&ps, allocator)
		return {}, nil, werr
	}

	in_buf: [HANDSHAKE_SIZE]byte
	if rerr := stream_read_all(&ps.stream, in_buf[:], allocator); rerr.kind != .None {
		peer_session_destroy(&ps, allocator)
		return {}, nil, rerr
	}

	ps.remote, err = decode_handshake(in_buf[:], allocator)
	if err.kind != .None {
		peer_session_destroy(&ps, allocator)
		return {}, nil, err
	}
	if ps.remote.info_hash != local.info_hash {
		peer_session_destroy(&ps, allocator)
		return {}, nil, peer_fail(.Protocol, "peer infohash mismatch", allocator)
	}

	ps.bitfield = bitfield_make(piece_count, allocator)
	stream_set_timeout(&ps.stream, DOWNLOAD_TIMEOUT, DOWNLOAD_TIMEOUT)

	if has_extension(local) && has_extension(ps.remote) {
		if xerr := send_extended_handshake(&ps.stream, listen_port, allocator); xerr.kind != .None {
			peer_session_destroy(&ps, allocator)
			return {}, nil, xerr
		}
	}

	for i in 0 ..< MAX_SKIP_MESSAGES {
		if bitfield_any(ps.bitfield) {
			// Prefer having the peer bitfield before leeching so rarest-first
			// has real availability data (not all-zeros → fake sequential).
			if !has_extension(ps.remote) || ps.got_extended || i >= 4 {
				break
			}
		}
		if !has_extension(ps.remote) && i > 2 {
			break
		}
		msg, merr := stream_read_message(&ps.stream, allocator)
		if merr.kind != .None {
			if merr.kind == .Timeout {
				if merr.message != "" {
					delete(merr.message, allocator)
				}
				break
			}
			peer_session_destroy(&ps, allocator)
			return {}, nil, merr
		}
		apply_wire_message(&ps, msg, allocator)
		message_destroy(&msg, allocator)
	}

	if want_metadata && ps.got_extended {
		size := ps.extended.metadata_size
		_, has_ut := extension_id(ps.extended, UT_METADATA)
		if has_ut && size > 0 {
			raw, ok, merr := fetch_metadata(&ps.stream, ps.extended, want_hash, allocator)
			if ok {
				metadata = raw
			} else if merr.kind != .None {
				if merr.message != "" {
					delete(merr.message, allocator)
				}
			}
		} else if has_ut {
			// Peer has no metadata — harvest PEX for seeds instead of burning rejects.
			stream_set_timeout(&ps.stream, 5 * time.Second, DOWNLOAD_TIMEOUT)
			harvest_pex_into(&ps, allocator)
			stream_set_timeout(&ps.stream, DOWNLOAD_TIMEOUT, DOWNLOAD_TIMEOUT)
		}
	}

	return ps, metadata, {}
}

// connect_session_pex is like connect_session but also returns ut_pex peers.
connect_session_pex :: proc(
	endpoint: net.Endpoint,
	local: Handshake,
	listen_port: u16 = 0,
	want_metadata: bool = false,
	want_hash: [20]u8 = {},
	timeout: time.Duration = HANDSHAKE_TIMEOUT,
	prefer_utp := true,
	allocator := context.allocator,
) -> (
	ps: Peer_Session,
	metadata: []byte,
	pex: []net.Endpoint,
	err: Error,
) {
	ps, metadata, err = connect_session(
		endpoint,
		local,
		0,
		listen_port,
		want_metadata,
		want_hash,
		timeout,
		prefer_utp,
		allocator,
	)
	if err.kind != .None {
		return ps, metadata, nil, err
	}
	if len(metadata) == 0 && ps.got_extended {
		stream_set_timeout(&ps.stream, 4 * time.Second, DOWNLOAD_TIMEOUT)
		harvest_pex_into(&ps, allocator)
		stream_set_timeout(&ps.stream, DOWNLOAD_TIMEOUT, DOWNLOAD_TIMEOUT)
	}
	if len(ps.pex) > 0 {
		pex = make([]net.Endpoint, len(ps.pex), allocator)
		copy(pex, ps.pex[:])
	}
	return ps, metadata, pex, {}
}

@(private)
send_extended_handshake :: proc(stream: ^Peer_Stream, listen_port: u16, allocator := context.allocator) -> Error {
	payload, perr := encode_extended_handshake(listen_port, allocator)
	if perr.kind != .None {
		return perr
	}
	defer delete(payload, allocator)
	return stream_write_message(stream, Message{id = .Extended, payload = payload}, allocator)
}

@(private)
bitfield_any :: proc(bf: Bitfield) -> bool {
	for b in bf.bits {
		if b != 0 {
			return true
		}
	}
	return false
}

@(private)
apply_wire_message :: proc(ps: ^Peer_Session, msg: Message, allocator := context.allocator) {
	if msg.keep_alive {
		return
	}
	switch msg.id {
	case .Choke:
		ps.peer_choking = true
	case .Unchoke:
		ps.peer_choking = false
	case .Interested, .Not_Interested, .Request, .Cancel, .Port, .Piece:
	case .Have:
		if index, ok := decode_have(msg.payload); ok {
			bitfield_set(&ps.bitfield, int(index))
		}
	case .Bitfield:
		count := ps.bitfield.count
		if count <= 0 {
			count = len(msg.payload) * 8
		}
		bitfield_destroy(&ps.bitfield, allocator)
		ps.bitfield = bitfield_from_bytes(msg.payload, count, allocator)
	case .Extended:
		if len(msg.payload) == 0 {
			return
		}
		if msg.payload[0] == EXT_HANDSHAKE_ID {
			ext, err := decode_extended_handshake(msg.payload, allocator)
			if err.kind == .None {
				extended_destroy(&ps.extended, allocator)
				ps.extended = ext
				ps.got_extended = true
			} else if err.message != "" {
				delete(err.message, allocator)
			}
			return
		}
		if ps.got_extended {
			if pex_id, ok := extension_id(ps.extended, UT_PEX); ok && msg.payload[0] == pex_id {
				append_pex_peers(&ps.pex, msg.payload, allocator)
			}
		}
	}
}

@(private)
swarm_should_stop :: proc(s: ^Swarm) -> bool {
	if s == nil {
		return false
	}
	if s.should_stop != nil {
		return s.should_stop(s.progress_user)
	}
	return false
}

@(private)
swarm_bind_stream :: proc(s: ^Swarm, slot: int, stream: ^Peer_Stream) {
	if s.on_stream != nil {
		s.on_stream(s.progress_user, slot, stream)
	}
}

@(private)
swarm_complete :: proc(s: ^Swarm) -> bool {
	for i in 0 ..< s.have.count {
		if !bitfield_has(s.have, i) {
			return false
		}
	}
	return s.have.count > 0
}

@(private)
swarm_endpoint_active_locked :: proc(s: ^Swarm, ep: net.Endpoint) -> bool {
	label := net.endpoint_to_string(ep, context.temp_allocator)
	for i in 0 ..< s.slots {
		if s.active_on[i] && s.active[i].endpoint == label {
			return true
		}
	}
	return false
}

// swarm_add_peers appends endpoints to the undialed pool, skipping duplicates
// already queued or currently live on an active slot.
swarm_add_peers :: proc(s: ^Swarm, eps: []net.Endpoint) {
	if s == nil || len(eps) == 0 {
		return
	}
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	for ep in eps {
		exists := false
		for have in s.peer_q {
			if have == ep {
				exists = true
				break
			}
		}
		if exists || swarm_endpoint_active_locked(s, ep) {
			continue
		}
		append(&s.peer_q, ep)
	}
}

@(private)
swarm_drain_offer :: proc(s: ^Swarm) {
	if s == nil || s.offer == nil {
		return
	}
	tmp: [dynamic]net.Endpoint
	tmp.allocator = context.temp_allocator
	peer_offer_drain(s.offer, &tmp)
	if len(tmp) > 0 {
		swarm_add_peers(s, tmp[:])
	}
}

@(private)
swarm_offer_stopped :: proc(s: ^Swarm) -> bool {
	if s == nil || s.offer == nil {
		return true
	}
	sync.lock(&s.offer.mu)
	defer sync.unlock(&s.offer.mu)
	return s.offer.stop
}

@(private)
swarm_next_endpoint :: proc(s: ^Swarm) -> (ep: net.Endpoint, label: string, ok: bool) {
	starved_at := time.tick_now()
	for {
		if swarm_complete(s) || swarm_should_stop(s) {
			return {}, "", false
		}
		swarm_drain_offer(s)

		sync.lock(&s.mu)
		if len(s.peer_q) > 0 {
			ep = s.peer_q[0]
			ordered_remove(&s.peer_q, 0)
			s.peers_tried += 1
			label = net.endpoint_to_string(ep, s.allocator)
			sync.unlock(&s.mu)
			return ep, label, true
		}
		live := s.peers_live
		has_listener := s.listener != 0
		sync.unlock(&s.mu)

		// Wait for PEX / maintenance / inbound rather than exiting immediately.
		offer_alive := !swarm_offer_stopped(s)
		if live > 0 || offer_alive || has_listener {
			starved_at = time.tick_now()
			time.sleep(PEER_WAIT_SLICE)
			continue
		}
		if time.tick_since(starved_at) < PEER_STARVE_WAIT {
			time.sleep(PEER_WAIT_SLICE)
			continue
		}
		return {}, "", false
	}
}

@(private)
swarm_claim_piece :: proc(s: ^Swarm, peer_bf: Bitfield) -> (index: int, ok: bool) {
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	if swarm_complete(s) {
		return 0, false
	}

	// Rarest-first: find minimum availability among pieces this peer can serve,
	// then pick uniformly at random among those (not lowest index — that looks
	// sequential when talking to complete seeds).
	peer_known := bitfield_any(peer_bf)
	best_avail := max(u16)
	n_best := 0

	for i in 0 ..< s.have.count {
		if bitfield_has(s.have, i) || bitfield_has(s.claimed, i) {
			continue
		}
		if peer_known && !bitfield_has(peer_bf, i) {
			continue
		}
		avail := s.availability[i] if i < len(s.availability) else 0
		if n_best == 0 || avail < best_avail {
			best_avail = avail
			n_best = 1
		} else if avail == best_avail {
			n_best += 1
		}
	}
	if n_best == 0 {
		return 0, false
	}

	pick := 0
	if n_best > 1 {
		pick = rand.int_max(n_best)
	}
	seen := 0
	for i in 0 ..< s.have.count {
		if bitfield_has(s.have, i) || bitfield_has(s.claimed, i) {
			continue
		}
		if peer_known && !bitfield_has(peer_bf, i) {
			continue
		}
		avail := s.availability[i] if i < len(s.availability) else 0
		if avail != best_avail {
			continue
		}
		if seen == pick {
			bitfield_set(&s.claimed, i)
			return i, true
		}
		seen += 1
	}
	return 0, false
}

@(private)
swarm_avail_add :: proc(s: ^Swarm, bf: Bitfield) {
	if s == nil || !bitfield_any(bf) {
		return
	}
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	n := min(bf.count, len(s.availability))
	for i in 0 ..< n {
		if bitfield_has(bf, i) {
			s.availability[i] += 1
		}
	}
}

@(private)
swarm_avail_remove :: proc(s: ^Swarm, bf: Bitfield) {
	if s == nil || !bitfield_any(bf) {
		return
	}
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	n := min(bf.count, len(s.availability))
	for i in 0 ..< n {
		if bitfield_has(bf, i) && s.availability[i] > 0 {
			s.availability[i] -= 1
		}
	}
}

@(private)
swarm_avail_note_have :: proc(s: ^Swarm, index: int) {
	if s == nil || index < 0 || index >= len(s.availability) {
		return
	}
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	s.availability[index] += 1
}

@(private)
swarm_peer_note_have :: proc(s: ^Swarm, ps: ^Peer_Session, index: int) {
	if ps == nil || index < 0 {
		return
	}
	if bitfield_has(ps.bitfield, index) {
		return
	}
	bitfield_set(&ps.bitfield, index)
	swarm_avail_note_have(s, index)
}

@(private)
swarm_peer_replace_bitfield :: proc(s: ^Swarm, ps: ^Peer_Session, data: []byte, allocator := context.allocator) {
	if ps == nil {
		return
	}
	swarm_avail_remove(s, ps.bitfield)
	count := ps.bitfield.count
	if count <= 0 {
		count = len(data) * 8
	}
	bitfield_destroy(&ps.bitfield, allocator)
	ps.bitfield = bitfield_from_bytes(data, count, allocator)
	swarm_avail_add(s, ps.bitfield)
}

@(private)
swarm_unclaim :: proc(s: ^Swarm, index: int) {
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	if index >= 0 && index < s.claimed.count {
		byte_i := index / 8
		bit := u8(0x80) >> uint(index % 8)
		s.claimed.bits[byte_i] &= ~bit
	}
}

@(private)
swarm_finish_piece :: proc(s: ^Swarm, index: int, data: []byte, allocator := context.allocator) -> Error {
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	if bitfield_has(s.have, index) {
		swarm_unclaim_locked(s, index)
		return {}
	}
	if serr := storage.write_piece(s.store, index, data, allocator); serr.kind != .None {
		swarm_unclaim_locked(s, index)
		return peer_fail(.IO, storage.error_string(serr), allocator)
	}
	bitfield_set(&s.have, index)
	swarm_unclaim_locked(s, index)
	s.pieces_got += 1
	return {}
}

@(private)
swarm_unclaim_locked :: proc(s: ^Swarm, index: int) {
	if index >= 0 && index < s.claimed.count {
		byte_i := index / 8
		bit := u8(0x80) >> uint(index % 8)
		s.claimed.bits[byte_i] &= ~bit
	}
}

@(private)
swarm_set_active :: proc(s: ^Swarm, slot: int, endpoint, client, transport: string, on: bool) {
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	if slot < 0 || slot >= s.slots {
		return
	}
	if s.active_on[slot] {
		delete(s.active[slot].endpoint, s.allocator)
		delete(s.active[slot].client, s.allocator)
		delete(s.active[slot].transport, s.allocator)
		s.active[slot] = {}
		s.active_on[slot] = false
		s.active_bytes[slot] = 0
		s.active_rate_bytes[slot] = 0
		s.active_rate_tick[slot] = {}
		s.active_rate[slot] = 0
	}
	if on {
		s.active[slot] = Active_Peer{
			endpoint  = strings.clone(endpoint, s.allocator),
			client    = strings.clone(client, s.allocator),
			transport = strings.clone(transport, s.allocator),
		}
		s.active_on[slot] = true
		s.active_bytes[slot] = 0
		s.active_rate_bytes[slot] = 0
		s.active_rate_tick[slot] = time.tick_now()
		s.active_rate[slot] = 0
	}
}

@(private)
swarm_note_recv :: proc(s: ^Swarm, slot: int, n: int) {
	if s == nil || n <= 0 || slot < 0 || slot >= s.slots {
		return
	}
	sync.lock(&s.mu)
	defer sync.unlock(&s.mu)
	if !s.active_on[slot] {
		return
	}
	s.active_bytes[slot] += i64(n)
	now := time.tick_now()
	dt := time.duration_seconds(time.tick_diff(s.active_rate_tick[slot], now))
	if dt >= 0.4 {
		gained := s.active_bytes[slot] - s.active_rate_bytes[slot]
		if gained < 0 {
			gained = 0
		}
		s.active_rate[slot] = i64(f64(gained) / dt)
		s.active_rate_bytes[slot] = s.active_bytes[slot]
		s.active_rate_tick[slot] = now
	}
}

@(private)
swarm_collect_active :: proc(s: ^Swarm) -> []Active_Peer {
	n := 0
	for i in 0 ..< s.slots {
		if s.active_on[i] {
			n += 1
		}
	}
	out := make([]Active_Peer, n, context.temp_allocator)
	j := 0
	for i in 0 ..< s.slots {
		if !s.active_on[i] {
			continue
		}
		out[j] = Active_Peer{
			endpoint  = strings.clone(s.active[i].endpoint, context.temp_allocator),
			client    = strings.clone(s.active[i].client, context.temp_allocator),
			transport = strings.clone(s.active[i].transport, context.temp_allocator),
			down_rate = s.active_rate[i],
		}
		j += 1
	}
	return out
}

@(private)
swarm_down_rate :: proc(s: ^Swarm) -> i64 {
	total: i64
	for i in 0 ..< s.slots {
		if s.active_on[i] {
			total += s.active_rate[i]
		}
	}
	return total
}

@(private)
swarm_emit :: proc(s: ^Swarm, event: Progress_Event, peer_label := "", peer_client := "") {
	if s.on_progress == nil {
		return
	}
	sync.lock(&s.mu)
	total := s.have.count
	done_n := 0
	done_bytes: i64
	have_flags := make([]bool, total, context.temp_allocator)
	for i in 0 ..< total {
		if bitfield_has(s.have, i) {
			done_n += 1
			done_bytes += metainfo.piece_length_at(s.info, i)
			have_flags[i] = true
		}
	}
	files := metainfo.file_progress(s.info, have_flags, context.temp_allocator)
	active := swarm_collect_active(s)
	rate := swarm_down_rate(s)
	have_bits := make([]byte, len(s.have.bits), context.temp_allocator)
	copy(have_bits, s.have.bits)
	p := Progress{
		event        = event,
		pieces_done  = done_n,
		pieces_total = total,
		bytes_done   = done_bytes,
		bytes_total  = metainfo.total_length(s.info),
		down_rate    = rate,
		peer         = peer_label,
		peer_client  = peer_client,
		peers_tried  = s.peers_tried,
		peers_live   = s.peers_live,
		peers_failed = s.peers_failed,
		active       = active,
		files        = files,
		have_bits    = have_bits,
	}
	sync.unlock(&s.mu)
	s.on_progress(p, s.progress_user)
}

@(private)
swarm_ingest_pex :: proc(s: ^Swarm, ps: ^Peer_Session, payload: []byte, allocator := context.allocator) {
	if s == nil || ps == nil || len(payload) == 0 {
		return
	}
	before := len(ps.pex)
	append_pex_peers(&ps.pex, payload, allocator)
	if len(ps.pex) > before {
		swarm_add_peers(s, ps.pex[before:])
	}
}

@(private)
swarm_maybe_send_pex :: proc(s: ^Swarm, ps: ^Peer_Session, allocator := context.allocator) {
	if s == nil || ps == nil || !ps.got_extended {
		return
	}
	pex_id, ok := extension_id(ps.extended, UT_PEX)
	if !ok {
		return
	}
	if time.tick_since(ps.pex_tick) < PEX_INTERVAL {
		return
	}
	ps.pex_tick = time.tick_now()

	added: [dynamic]net.Endpoint
	added.allocator = context.temp_allocator
	sync.lock(&s.mu)
	for i in 0 ..< s.slots {
		if !s.active_on[i] || s.active[i].endpoint == "" {
			continue
		}
		// active labels are "ip:port" strings — parse back if possible via peer_q/live only.
		// Prefer endpoints still in the pool / known from this peer's view is hard;
		// publish other live peer endpoints by re-parsing the label.
		ep, pok := net.parse_endpoint(s.active[i].endpoint)
		if !pok {
			continue
		}
		skip := false
		for have in ps.pex_sent {
			if have == ep {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		append(&added, ep)
		if len(added) >= PEX_MAX_PEERS {
			break
		}
	}
	sync.unlock(&s.mu)
	if len(added) == 0 {
		return
	}
	payload, err := encode_pex_message(pex_id, added[:], nil, allocator)
	if err.kind != .None {
		if err.message != "" {
			delete(err.message, allocator)
		}
		return
	}
	defer delete(payload, allocator)
	if werr := stream_write_message(&ps.stream, Message{id = .Extended, payload = payload}, allocator); werr.kind != .None {
		if werr.message != "" {
			delete(werr.message, allocator)
		}
		return
	}
	clear(&ps.pex_sent)
	for ep in added {
		append(&ps.pex_sent, ep)
	}
}

@(private)
swarm_worker :: proc(t: ^thread.Thread) {
	s := cast(^Swarm)t.data
	slot := t.user_index
	allocator := s.allocator

	if slot == s.accept_slot {
		swarm_accept_loop(s, slot, allocator)
		return
	}

	for {
		if swarm_complete(s) || swarm_should_stop(s) {
			break
		}
		ep, label, ok := swarm_next_endpoint(s)
		if !ok {
			break
		}
		swarm_emit(s, .Peer_Try, label, "")
		log.infof("swarm: dial %s …", label)

		ps, _, cerr := connect_session(
			ep,
			s.local,
			s.have.count,
			s.listen_port,
			false,
			s.local.info_hash,
			HANDSHAKE_TIMEOUT,
			true,
			allocator,
		)
		if cerr.kind != .None {
			sync.lock(&s.mu)
			s.peers_failed += 1
			sync.unlock(&s.mu)
			log.infof("swarm: fail %s: %s", label, error_string(cerr))
			if cerr.message != "" {
				delete(cerr.message, allocator)
			}
			swarm_emit(s, .Peer_Fail, label, "")
			delete(label, allocator)
			continue
		}

		if len(ps.pex) > 0 {
			swarm_add_peers(s, ps.pex[:])
		}

		client_name := ps.extended.client if ps.got_extended else ""
		via := stream_label(&ps.stream)
		sync.lock(&s.mu)
		s.peers_live += 1
		sync.unlock(&s.mu)
		swarm_avail_add(s, ps.bitfield)
		swarm_set_active(s, slot, label, client_name, via, true)
		swarm_bind_stream(s, slot, &ps.stream)
		log.infof("swarm: live %s via %s client=%q", label, via, client_name)
		swarm_emit(s, .Peer_Live, label, client_name)

		_, _ = leech_from_peer(s, &ps, label, slot, allocator)

		swarm_bind_stream(s, slot, nil)
		swarm_set_active(s, slot, "", "", "", false)
		swarm_avail_remove(s, ps.bitfield)
		sync.lock(&s.mu)
		if s.peers_live > 0 {
			s.peers_live -= 1
		}
		sync.unlock(&s.mu)
		peer_session_destroy(&ps, allocator)
		delete(label, allocator)

		if swarm_complete(s) || swarm_should_stop(s) {
			break
		}
	}
}

@(private)
swarm_accept_loop :: proc(s: ^Swarm, slot: int, allocator := context.allocator) {
	for {
		if swarm_complete(s) || swarm_should_stop(s) {
			return
		}
		if s.listener == 0 {
			return
		}
		ps, _, aerr := accept_session(
			s.listener,
			s.local,
			s.listen_port,
			false,
			{},
			1 * time.Second,
			allocator,
			s.on_stream,
			s.progress_user,
			slot,
		)
		if aerr.kind != .None {
			if aerr.message != "" {
				delete(aerr.message, allocator)
			}
			peer_session_destroy(&ps, allocator)
			continue
		}

		// Ensure piece-count bitfield if the peer has not sent one yet.
		if ps.bitfield.count != s.have.count && ps.bitfield.count == 0 {
			bitfield_destroy(&ps.bitfield, allocator)
			ps.bitfield = bitfield_make(s.have.count, allocator)
		}

		label: string
		if ps.stream.remote.address != nil {
			label = net.endpoint_to_string(ps.stream.remote, allocator)
		} else {
			label = strings.clone("inbound", allocator)
		}
		swarm_emit(s, .Peer_Try, label, "")

		if len(ps.pex) > 0 {
			swarm_add_peers(s, ps.pex[:])
		}

		client_name := ps.extended.client if ps.got_extended else ""
		via := stream_label(&ps.stream)
		sync.lock(&s.mu)
		s.peers_tried += 1
		s.peers_live += 1
		sync.unlock(&s.mu)
		swarm_avail_add(s, ps.bitfield)
		swarm_set_active(s, slot, label, client_name, via, true)
		swarm_bind_stream(s, slot, &ps.stream)
		log.infof("swarm: live %s via %s client=%q (inbound)", label, via, client_name)
		swarm_emit(s, .Peer_Live, label, client_name)

		_, _ = leech_from_peer(s, &ps, label, slot, allocator)

		swarm_bind_stream(s, slot, nil)
		swarm_set_active(s, slot, "", "", "", false)
		swarm_avail_remove(s, ps.bitfield)
		sync.lock(&s.mu)
		if s.peers_live > 0 {
			s.peers_live -= 1
		}
		sync.unlock(&s.mu)
		peer_session_destroy(&ps, allocator)
		delete(label, allocator)
	}
}

@(private)
leech_from_peer :: proc(
	s: ^Swarm,
	ps: ^Peer_Session,
	peer_label: string,
	slot: int,
	allocator := context.allocator,
) -> (
	pieces: int,
	err: Error,
) {
	if !ps.am_interested {
		if werr := write_id(&ps.stream, .Interested, allocator); werr.kind != .None {
			return 0, werr
		}
		ps.am_interested = true
	}
	if ps.peer_choking {
		if uerr := wait_unchoke(ps, s, allocator); uerr.kind != .None {
			return 0, uerr
		}
	}

	for {
		if swarm_complete(s) || swarm_should_stop(s) {
			return pieces, {}
		}
		swarm_maybe_send_pex(s, ps, allocator)
		index, ok := swarm_claim_piece(s, ps.bitfield)
		if !ok {
			return pieces, {}
		}

		plen := int(metainfo.piece_length_at(s.info, index))
		if plen <= 0 {
			swarm_unclaim(s, index)
			continue
		}
		buf := make([]byte, plen, allocator)
		got := make([]bool, (plen + BLOCK_SIZE - 1) / BLOCK_SIZE, allocator)

		derr := download_piece(ps, u32(index), buf, got, s, slot, allocator)
		if derr.kind != .None {
			delete(buf, allocator)
			delete(got, allocator)
			swarm_unclaim(s, index)
			if derr.kind == .Cancelled || swarm_should_stop(s) {
				if derr.message != "" {
					delete(derr.message, allocator)
				}
				return pieces, {}
			}
			return pieces, derr
		}
		if !metainfo.verify_piece(s.info, index, buf) {
			delete(buf, allocator)
			delete(got, allocator)
			swarm_unclaim(s, index)
			return pieces, peer_fail(.Protocol, "piece hash mismatch", allocator)
		}
		ferr := swarm_finish_piece(s, index, buf, allocator)
		delete(buf, allocator)
		delete(got, allocator)
		if ferr.kind != .None {
			return pieces, ferr
		}
		_ = write_have(&ps.stream, u32(index), allocator)
		pieces += 1

		client_name := ps.extended.client if ps.got_extended else ""
		swarm_emit(s, .Piece, peer_label, client_name)
	}
}

@(private)
wait_unchoke :: proc(ps: ^Peer_Session, s: ^Swarm = nil, allocator := context.allocator) -> Error {
	for _ in 0 ..< DOWNLOAD_MSGS {
		if !ps.peer_choking {
			return {}
		}
		msg, err := stream_read_message(&ps.stream, allocator)
		if err.kind != .None {
			return err
		}
		#partial switch msg.id {
		case .Unchoke:
			ps.peer_choking = false
		case .Choke:
			ps.peer_choking = true
		case .Have:
			if index, ok := decode_have(msg.payload); ok {
				swarm_peer_note_have(s, ps, int(index))
			}
		case .Bitfield:
			swarm_peer_replace_bitfield(s, ps, msg.payload, allocator)
		case .Extended:
			if ps.got_extended && len(msg.payload) > 0 {
				if pex_id, ok := extension_id(ps.extended, UT_PEX); ok && msg.payload[0] == pex_id {
					swarm_ingest_pex(s, ps, msg.payload, allocator)
				}
			}
		}
		message_destroy(&msg, allocator)
		if !ps.peer_choking {
			return {}
		}
	}
	return peer_fail(.Timeout, "timed out waiting for unchoke", allocator)
}

@(private)
download_piece :: proc(
	ps: ^Peer_Session,
	index: u32,
	buf: []byte,
	got: []bool,
	s: ^Swarm = nil,
	slot: int = -1,
	allocator := context.allocator,
) -> Error {
	pending := 0
	next_begin := 0
	received := 0
	blocks := len(got)

	for received < blocks {
		if swarm_should_stop(s) {
			return peer_fail(.Cancelled, "download stopped", allocator)
		}
		for pending < MAX_PIPELINE && next_begin < len(buf) {
			if ps.peer_choking {
				break
			}
			block_i := next_begin / BLOCK_SIZE
			if got[block_i] {
				next_begin += BLOCK_SIZE
				continue
			}
			length := BLOCK_SIZE
			if next_begin + length > len(buf) {
				length = len(buf) - next_begin
			}
			if werr := write_request(&ps.stream, index, u32(next_begin), u32(length), allocator); werr.kind != .None {
				return werr
			}
			pending += 1
			next_begin += length
		}

		if ps.peer_choking {
			if uerr := wait_unchoke(ps, s, allocator); uerr.kind != .None {
				return uerr
			}
			pending = 0
			next_begin = 0
			for i in 0 ..< blocks {
				if !got[i] {
					next_begin = i * BLOCK_SIZE
					break
				}
			}
			continue
		}

		msg, err := stream_read_message(&ps.stream, allocator)
		if err.kind != .None {
			return err
		}
		defer message_destroy(&msg, allocator)

		if msg.keep_alive {
			continue
		}
		switch msg.id {
		case .Choke:
			ps.peer_choking = true
			pending = 0
		case .Unchoke:
			ps.peer_choking = false
		case .Have:
			if idx, ok := decode_have(msg.payload); ok {
				swarm_peer_note_have(s, ps, int(idx))
			}
		case .Bitfield:
			swarm_peer_replace_bitfield(s, ps, msg.payload, allocator)
		case .Piece:
			pidx, begin, block, ok := decode_piece(msg.payload)
			if !ok || pidx != index {
				continue
			}
			if int(begin) + len(block) > len(buf) {
				return peer_fail(.Protocol, "piece block out of range", allocator)
			}
			bi := int(begin) / BLOCK_SIZE
			if bi < len(got) && !got[bi] {
				copy(buf[begin:], block)
				got[bi] = true
				received += 1
				pending -= 1
				if pending < 0 {
					pending = 0
				}
				swarm_note_recv(s, slot, len(block))
			}
		case .Extended:
			if ps.got_extended && len(msg.payload) > 0 {
				if pex_id, ok := extension_id(ps.extended, UT_PEX); ok && msg.payload[0] == pex_id {
					swarm_ingest_pex(s, ps, msg.payload, allocator)
				} else if msg.payload[0] == EXT_HANDSHAKE_ID {
					apply_wire_message(ps, msg, allocator)
				}
			}
		case .Interested, .Not_Interested, .Request, .Cancel, .Port:
		}
	}
	return {}
}

// Download as much as possible from a list of peers in parallel.
// initial_have is an optional wire-format bitfield of already-complete pieces (resume).
// listener, when non-zero, enables inbound accepts during the download.
// offer, when non-nil, is drained for peers discovered by session maintenance.
download_torrent :: proc(
	endpoints: []net.Endpoint,
	local: Handshake,
	info: metainfo.Info,
	store: ^storage.Store,
	listen_port: u16 = 0,
	on_progress: Progress_Proc = nil,
	progress_user: rawptr = nil,
	should_stop: Stop_Proc = nil,
	on_stream: Stream_Proc = nil,
	initial_have: []byte = nil,
	listener: net.TCP_Socket = 0,
	offer: ^Peer_Offer = nil,
	allocator := context.allocator,
) -> (
	pieces: int,
	err: Error,
) {
	total := metainfo.piece_count(info)
	if total == 0 {
		return 0, peer_fail(.Invalid, "no pieces to download", allocator)
	}

	have := bitfield_make(total, allocator)
	if len(initial_have) > 0 {
		n := min(len(initial_have), len(have.bits))
		copy(have.bits, initial_have[:n])
	}
	got := 0
	for i in 0 ..< total {
		if bitfield_has(have, i) {
			got += 1
		}
	}

	outbound := clamp(max(len(endpoints), 1), 1, MAX_SWARM_WORKERS)
	accept_slot := -1
	workers := outbound
	if listener != 0 {
		accept_slot = outbound
		workers += 1
	}

	swarm := Swarm{
		info              = info,
		store             = store,
		local             = local,
		listen_port       = listen_port,
		have              = have,
		claimed           = bitfield_make(total, allocator),
		availability      = make([]u16, total, allocator),
		peer_q            = make([dynamic]net.Endpoint, 0, max(len(endpoints), 16), allocator),
		listener          = listener,
		offer             = offer,
		pieces_got        = got,
		on_progress       = on_progress,
		progress_user     = progress_user,
		should_stop       = should_stop,
		on_stream         = on_stream,
		slots             = workers,
		accept_slot       = accept_slot,
		active            = make([]Active_Peer, workers, allocator),
		active_on         = make([]bool, workers, allocator),
		active_bytes      = make([]i64, workers, allocator),
		active_rate_bytes = make([]i64, workers, allocator),
		active_rate_tick  = make([]time.Tick, workers, allocator),
		active_rate       = make([]i64, workers, allocator),
		allocator         = allocator,
	}
	for ep in endpoints {
		append(&swarm.peer_q, ep)
	}
	defer {
		bitfield_destroy(&swarm.have, allocator)
		bitfield_destroy(&swarm.claimed, allocator)
		delete(swarm.availability, allocator)
		delete(swarm.peer_q)
		for i in 0 ..< swarm.slots {
			if swarm.active_on[i] {
				delete(swarm.active[i].endpoint, allocator)
				delete(swarm.active[i].client, allocator)
				delete(swarm.active[i].transport, allocator)
			}
		}
		delete(swarm.active, allocator)
		delete(swarm.active_on, allocator)
		delete(swarm.active_bytes, allocator)
		delete(swarm.active_rate_bytes, allocator)
		delete(swarm.active_rate_tick, allocator)
		delete(swarm.active_rate, allocator)
	}

	if swarm_complete(&swarm) {
		swarm_emit(&swarm, .Piece, "", "")
		return swarm.pieces_got, {}
	}

	threads := make([]^thread.Thread, workers, allocator)
	defer delete(threads, allocator)

	swarm_emit(&swarm, .Peer_Try, "", "")

	for i in 0 ..< workers {
		t := thread.create(swarm_worker)
		t.data = &swarm
		t.user_index = i
		threads[i] = t
		thread.start(t)
	}
	for t in threads {
		thread.join(t)
		thread.destroy(t)
	}

	pieces = swarm.pieces_got
	if swarm_should_stop(&swarm) {
		return pieces, {}
	}
	if !swarm_complete(&swarm) {
		return pieces, peer_fail(.Protocol, "download incomplete", allocator)
	}
	return pieces, {}
}

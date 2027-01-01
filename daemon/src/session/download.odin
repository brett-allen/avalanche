package session

import "core:fmt"
import "core:log"
import "core:mem"
import "core:net"
import "core:strings"
import "core:sync"
import "core:thread"
import "core:time"
import "avalanche:dht"
import "avalanche:metainfo"
import "avalanche:peer"
import "avalanche:storage"
import "avalanche:tracker"

MAX_ANNOUNCE_PEERS :: 200
MAX_METADATA_PEERS :: 64
// Short TCP dials; µTP-first was burning ~800ms per dead peer before falling back.
METADATA_DIAL_TIMEOUT :: 1500 * time.Millisecond
METADATA_PARALLEL :: 8

Download_Result :: struct {
	pieces: int,
	path:   string,
}

// Meta_Status_Proc reports dial progress while hunting for BEP 9 metadata.
Meta_Status_Proc :: proc(tried, connected: int, user: rawptr)

session_fail :: proc(kind: Error_Kind, msg: string, allocator := context.allocator) -> Error {
	return Error{kind = kind, message = strings.clone(msg, allocator)}
}

@(private)
append_unique_peer :: proc(peers: ^[dynamic]tracker.Peer_Addr, ep: net.Endpoint) -> bool {
	for have in peers {
		if have.endpoint == ep {
			return false
		}
	}
	append(peers, tracker.Peer_Addr{endpoint = ep})
	return true
}

collect_swarm :: proc(
	client: Client,
	magnet: metainfo.Magnet,
	allocator := context.allocator,
	event: tracker.Event = .Started,
	on_progress: proc(msg: string, user: rawptr) = nil,
	user: rawptr = nil,
) -> (
	peers: [dynamic]tracker.Peer_Addr,
	err: Error,
) {
	peers = make([dynamic]tracker.Peer_Addr, 0, 64, allocator)

	// Trackers first — usually returns something within a few seconds.
	req := announce_request(client, magnet, event)
	ev := tracker.event_string(event)
	tracker_peers := 0
	n_trackers := len(magnet.trackers)
	for url, i in magnet.trackers {
		if len(peers) >= MAX_ANNOUNCE_PEERS {
			break
		}
		if !tracker.is_udp_tracker(url) && !tracker.is_http_tracker(url) {
			log.infof("tracker: skip %s (unsupported scheme)", url)
			continue
		}
		if on_progress != nil {
			on_progress(fmt.tprintf("announce %d/%d…", i + 1, n_trackers), user)
		}
		log.infof("tracker: announce %s event=%s …", url, ev)
		res, aerr := tracker.announce(url, req, allocator)
		if aerr.kind != .None {
			log.warnf("tracker: announce failed %s event=%s: %s", url, ev, aerr.message)
			if aerr.message != "" {
				delete(aerr.message, allocator)
			}
			continue
		}
		before := len(peers)
		for p in res.peers {
			_ = append_unique_peer(&peers, p.endpoint)
			if len(peers) >= MAX_ANNOUNCE_PEERS {
				break
			}
		}
		added := len(peers) - before
		tracker_peers += added
		log.infof("tracker: announce ok %s event=%s peers=%d complete=%d incomplete=%d (+%d unique) interval=%d",
			url, ev, len(res.peers), res.complete, res.incomplete, added, res.interval)
		if on_progress != nil {
			on_progress(fmt.tprintf("announce %d/%d · +%d peers", i + 1, n_trackers, added), user)
		}
		tracker.announce_destroy(&res)
	}

	// DHT fills in dialable peers trackers miss (esp. for magnets).
	dht_added := 0
	if client.dht != nil && len(peers) < MAX_ANNOUNCE_PEERS {
		info_hash := dht.Node_ID(magnet.info_hash)
		if on_progress != nil {
			on_progress("dht get_peers…", user)
		}
		log.infof("dht: get_peers …")
		dht_peers, derr := dht.get_peers(client.dht, info_hash, allocator)
		if derr.kind != .None {
			log.warnf("dht: get_peers failed: %s", derr.message)
			if derr.message != "" {
				delete(derr.message, allocator)
			}
		} else {
			before := len(peers)
			for ep in dht_peers {
				_ = append_unique_peer(&peers, ep)
				if len(peers) >= MAX_ANNOUNCE_PEERS {
					break
				}
			}
			dht_added = len(peers) - before
			log.infof("dht: get_peers ok returned=%d (+%d unique)", len(dht_peers), dht_added)
			delete(dht_peers, allocator)
		}
	}
	log.infof("swarm: collected %d peers (trackers +%d, dht +%d) event=%s",
		len(peers), tracker_peers, dht_added, ev)
	return peers, {}
}

@(private)
remember_pex_peer :: proc(peers: ^[dynamic]tracker.Peer_Addr, endpoints: ^[dynamic]net.Endpoint, ep: net.Endpoint) -> bool {
	if peers == nil || endpoints == nil {
		return false
	}
	for have in endpoints {
		if have == ep {
			return false
		}
	}
	append(endpoints, ep)
	_ = append_unique_peer(peers, ep)
	return true
}

@(private)
Meta_Hunt :: struct {
	mu:          sync.Mutex,
	local:       peer.Handshake,
	listen_port: u16,
	want_hash:   [20]u8,
	endpoints:   []net.Endpoint,
	next:        int,
	tried:       int,
	connected:   int,
	done:        bool,
	raw:         []byte,
	allocator:   mem.Allocator,
	on_status:   Meta_Status_Proc,
	user:        rawptr,
	logger:      log.Logger,
}

@(private)
meta_claim :: proc(h: ^Meta_Hunt) -> (ep: net.Endpoint, tried, connected: int, ok: bool) {
	sync.lock(&h.mu)
	if h.done || h.tried >= MAX_METADATA_PEERS || h.next >= len(h.endpoints) {
		sync.unlock(&h.mu)
		return {}, 0, 0, false
	}
	ep = h.endpoints[h.next]
	h.next += 1
	h.tried += 1
	tried = h.tried
	connected = h.connected
	sync.unlock(&h.mu)
	return ep, tried, connected, true
}

@(private)
meta_note_connected :: proc(h: ^Meta_Hunt) -> (tried, connected: int) {
	sync.lock(&h.mu)
	h.connected += 1
	tried = h.tried
	connected = h.connected
	sync.unlock(&h.mu)
	return
}

@(private)
meta_take_raw :: proc(h: ^Meta_Hunt, raw: []byte) -> bool {
	sync.lock(&h.mu)
	defer sync.unlock(&h.mu)
	if h.done || len(raw) == 0 {
		return false
	}
	h.raw = raw
	h.done = true
	return true
}

@(private)
meta_worker :: proc(th: ^thread.Thread) {
	h := cast(^Meta_Hunt)th.data
	if h == nil {
		return
	}
	if h.logger.procedure != nil {
		context.logger = h.logger
	}
	alloc := h.allocator

	for {
		sync.lock(&h.mu)
		finished := h.done
		sync.unlock(&h.mu)
		if finished {
			return
		}

		ep, tried, connected, ok := meta_claim(h)
		if !ok {
			return
		}
		if h.on_status != nil {
			h.on_status(tried, connected, h.user)
		}
		ep_s := net.endpoint_to_string(ep, context.temp_allocator)

		// TCP-first for metadata: most ut_metadata peers speak TCP; µTP-first
		// was spending CONNECT_TIMEOUT on peers that only answer on TCP.
		ps, raw, pex, err := peer.connect_session_pex(
			ep,
			h.local,
			h.listen_port,
			true,
			h.want_hash,
			METADATA_DIAL_TIMEOUT,
			false, // prefer_utp
			alloc,
		)
		delete(pex, alloc)
		if err.kind != .None {
			log.debugf("metadata: dial %s failed: %s", ep_s, err.message)
			if err.message != "" {
				delete(err.message, alloc)
			}
			peer.peer_session_destroy(&ps, alloc)
			continue
		}
		tried, connected = meta_note_connected(h)
		if h.on_status != nil {
			h.on_status(tried, connected, h.user)
		}
		client_name := ps.extended.client if ps.got_extended else ""
		log.infof("metadata: connected %s via tcp client=%q bytes=%d",
			ep_s, client_name, len(raw))
		peer.peer_session_destroy(&ps, alloc)
		if len(raw) == 0 {
			continue
		}
		if meta_take_raw(h, raw) {
			log.infof("metadata: got info from %s (%d bytes)", ep_s, len(raw))
			return
		}
		delete(raw, alloc)
	}
}

ensure_metadata :: proc(
	client: Client,
	tor: ^Torrent_Session,
	peers: ^[dynamic]tracker.Peer_Addr,
	allocator := context.allocator,
	listener: net.TCP_Socket = 0,
	on_status: Meta_Status_Proc = nil,
	user: rawptr = nil,
) -> Error {
	if tor.has_meta {
		return {}
	}
	peer_count := len(peers^) if peers != nil else 0
	if peers == nil || (peer_count == 0 && listener == 0) {
		return session_fail(.Invalid, "could not fetch torrent metadata from peers", allocator)
	}

	log.infof("metadata: fetching from up to %d peers (%d parallel, tcp, inbound=%v)",
		min(peer_count, MAX_METADATA_PEERS), METADATA_PARALLEL, listener != 0)

	local := peer.make_handshake(transmute([20]u8)tor.magnet.info_hash, client.peer_id)
	want_hash := transmute([20]u8)tor.magnet.info_hash

	endpoints := make([dynamic]net.Endpoint, 0, max(peer_count, 1), allocator)
	defer delete(endpoints)
	for p in peers {
		append(&endpoints, p.endpoint)
	}

	owns_listener := false
	listen_sock := listener
	if listen_sock == 0 {
		created, lerr := peer.listen_peers(client.listen_port, allocator)
		if lerr.kind == .None {
			listen_sock = created
			owns_listener = true
			log.infof("metadata: listening for inbound peers on tcp/%d", int(client.listen_port))
		} else {
			log.debugf("metadata: could not listen: %s", lerr.message)
			if lerr.message != "" {
				delete(lerr.message, allocator)
			}
		}
	} else {
		log.infof("metadata: using shared listen socket on tcp/%d", int(client.listen_port))
	}
	defer if owns_listener && listen_sock != 0 {
		net.close(listen_sock)
	}

	hunt := Meta_Hunt{
		local       = local,
		listen_port = client.listen_port,
		want_hash   = want_hash,
		endpoints   = endpoints[:],
		allocator   = allocator,
		on_status   = on_status,
		user        = user,
		logger      = context.logger,
	}

	n_workers := min(METADATA_PARALLEL, max(1, len(endpoints)))
	workers := make([]^thread.Thread, n_workers, allocator)
	defer delete(workers)
	for i in 0 ..< n_workers {
		th := thread.create(meta_worker)
		th.data = &hunt
		th.init_context = context
		workers[i] = th
		thread.start(th)
	}

	// Main thread also probes inbound while workers dial out.
	for {
		sync.lock(&hunt.mu)
		finished := hunt.done
		tried := hunt.tried
		exhausted := hunt.next >= len(hunt.endpoints) || tried >= MAX_METADATA_PEERS
		sync.unlock(&hunt.mu)
		if finished {
			break
		}

		workers_alive := false
		for th in workers {
			if th != nil && !thread.is_done(th) {
				workers_alive = true
				break
			}
		}
		if !workers_alive && exhausted {
			break
		}

		if listen_sock != 0 {
			ps, raw, aerr := peer.accept_session(
				listen_sock,
				local,
				client.listen_port,
				true,
				want_hash,
				200 * time.Millisecond,
				allocator,
			)
			if aerr.kind != .None {
				if aerr.message != "" {
					delete(aerr.message, allocator)
				}
				peer.peer_session_destroy(&ps, allocator)
			} else {
				tried, connected := meta_note_connected(&hunt)
				if hunt.on_status != nil {
					hunt.on_status(tried, connected, hunt.user)
				}
				if len(raw) > 0 {
					if meta_take_raw(&hunt, raw) {
						log.infof("metadata: got info from inbound peer (%d bytes)", len(raw))
						peer.peer_session_destroy(&ps, allocator)
						break
					}
					delete(raw, allocator)
				}
				for ep in ps.pex {
					_ = append_unique_peer(peers, ep)
				}
				peer.peer_session_destroy(&ps, allocator)
			}
		} else {
			time.sleep(50 * time.Millisecond)
		}
	}

	for th in workers {
		if th != nil {
			thread.join(th)
			thread.destroy(th)
		}
	}

	sync.lock(&hunt.mu)
	raw := hunt.raw
	ok := hunt.done && len(raw) > 0
	tried := hunt.tried
	sync.unlock(&hunt.mu)

	if !ok {
		log.warnf("metadata: failed after contacting %d peers (queue=%d)", tried, len(endpoints))
		return session_fail(.Invalid, "could not fetch torrent metadata from peers", allocator)
	}

	info, ih, ierr := metainfo.parse_info(raw, allocator)
	if ierr.kind != .None {
		delete(raw, allocator)
		return session_fail(.Invalid, "could not parse torrent metadata", allocator)
	}
	if ih != tor.magnet.info_hash {
		delete(raw, allocator)
		metainfo.info_destroy(&info, allocator)
		return session_fail(.Invalid, "metadata infohash mismatch", allocator)
	}
	tor.meta.info = info
	tor.meta.info_hash = ih
	tor.meta.info_raw = raw
	tor.has_meta = true
	log.infof("metadata: got info name=%q length=%d",
		info.name, metainfo.total_length(info))
	return {}
}

download :: proc(
	client: ^Client,
	tor: ^Torrent_Session,
	output: string,
	on_progress: peer.Progress_Proc = nil,
	progress_user: rawptr = nil,
	allocator := context.allocator,
) -> (
	result: Download_Result,
	err: Error,
) {
	if client == nil || tor == nil {
		return {}, session_fail(.Invalid, "nil session", allocator)
	}
	root := output if output != "" else "downloads"

	peers, perr := collect_swarm(client^, tor.magnet, allocator)
	defer delete(peers)
	_ = perr
	if len(peers) == 0 {
		return {}, session_fail(.Invalid, "no peers from trackers or DHT", allocator)
	}

	if merr := ensure_metadata(client^, tor, &peers, allocator); merr.kind != .None {
		return {}, merr
	}

	store, serr := storage.open(root, tor.meta.info, allocator)
	if serr.kind != .None {
		err = session_fail(.Invalid, storage.error_string(serr), allocator)
		if serr.message != "" {
			delete(serr.message, allocator)
		}
		return {}, err
	}
	defer storage.close(&store, allocator)

	local := peer.make_handshake(transmute([20]u8)tor.meta.info_hash, client.peer_id)
	endpoints: [dynamic]net.Endpoint
	defer delete(endpoints)
	for p in peers {
		append(&endpoints, p.endpoint)
	}

	n, derr := peer.download_torrent(
		endpoints[:],
		local,
		tor.meta.info,
		&store,
		client.listen_port,
		on_progress,
		progress_user,
		nil,
		nil,
		nil,
		0,
		nil,
		allocator,
	)
	result.pieces = n
	result.path = strings.clone(root, allocator)
	if derr.kind != .None {
		msg := peer.error_string(derr)
		if derr.message != "" {
			out := session_fail(.Invalid, msg, allocator)
			delete(derr.message, allocator)
			return result, out
		}
		return result, session_fail(.Invalid, msg, allocator)
	}
	return result, {}
}

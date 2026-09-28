package session

import "core:log"
import "core:net"
import "core:strings"
import "core:time"
import "avalanche:dht"
import "avalanche:metainfo"
import "avalanche:peer"
import "avalanche:storage"
import "avalanche:tracker"

MAX_ANNOUNCE_PEERS :: 200
MAX_METADATA_PEERS :: 64
METADATA_DIAL_TIMEOUT :: 3 * time.Second

Download_Result :: struct {
	pieces: int,
	path:   string,
}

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
) -> (
	peers: [dynamic]tracker.Peer_Addr,
	err: Error,
) {
	peers = make([dynamic]tracker.Peer_Addr, 0, 64, allocator)

	// Trackers first — usually returns something within a few seconds.
	req := announce_request(client, magnet, event)
	tracker_peers := 0
	for url in magnet.trackers {
		if len(peers) >= MAX_ANNOUNCE_PEERS {
			break
		}
		if !tracker.is_udp_tracker(url) && !tracker.is_http_tracker(url) {
			continue
		}
		res, aerr := tracker.announce(url, req, allocator)
		if aerr.kind != .None {
			log.debugf("tracker: announce failed %s: %s", url, aerr.message)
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
		log.infof("tracker: %s peers=%d complete=%d incomplete=%d (+%d unique)",
			url, len(res.peers), res.complete, res.incomplete, added)
		tracker.announce_destroy(&res)
	}

	// DHT fills in dialable peers trackers miss (esp. for magnets).
	dht_added := 0
	if client.dht != nil && len(peers) < MAX_ANNOUNCE_PEERS {
		info_hash := dht.Node_ID(magnet.info_hash)
		log.info("dht: get_peers …")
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
			log.infof("dht: get_peers returned %d (+%d unique)", len(dht_peers), dht_added)
			delete(dht_peers, allocator)
		}
	}
	log.infof("swarm: %d peers (trackers +%d, dht +%d)", len(peers), tracker_peers, dht_added)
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

ensure_metadata :: proc(
	client: Client,
	tor: ^Torrent_Session,
	peers: ^[dynamic]tracker.Peer_Addr,
	allocator := context.allocator,
	listener: net.TCP_Socket = 0,
) -> Error {
	if tor.has_meta {
		return {}
	}
	peer_count := len(peers^) if peers != nil else 0
	if peers == nil || (peer_count == 0 && listener == 0) {
		return session_fail(.Invalid, "could not fetch torrent metadata from peers", allocator)
	}

	log.infof("metadata: fetching from up to %d peers (inbound=%v)",
		min(peer_count, MAX_METADATA_PEERS), listener != 0)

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

	tried := 0
	next := 0
	for tried < MAX_METADATA_PEERS {
		// Prefer outbound dials; occasionally accept inbound.
		if listen_sock != 0 && (next >= len(endpoints) || tried % 4 == 3) {
			ps, raw, aerr := peer.accept_session(
				listen_sock,
				local,
				client.listen_port,
				true,
				want_hash,
				1 * time.Second,
				allocator,
			)
			if aerr.kind != .None {
				if aerr.message != "" {
					delete(aerr.message, allocator)
				}
				peer.peer_session_destroy(&ps, allocator)
			} else {
				tried += 1
				if len(raw) > 0 {
					info, ih, ierr := metainfo.parse_info(raw, allocator)
					if ierr.kind == .None && ih == tor.magnet.info_hash {
						tor.meta.info = info
						tor.meta.info_hash = ih
						tor.meta.info_raw = raw // take ownership
						tor.has_meta = true
						peer.peer_session_destroy(&ps, allocator)
						log.infof("metadata: got %d bytes from inbound peer (name=%q)",
							int(metainfo.total_length(info)), info.name)
						return {}
					}
					delete(raw, allocator)
					peer.peer_session_destroy(&ps, allocator)
					if ierr.kind == .None {
						metainfo.info_destroy(&info, allocator)
					}
					continue
				}
				pex_n := 0
				for ep in ps.pex {
					if remember_pex_peer(peers, &endpoints, ep) {
						pex_n += 1
					}
				}
				if pex_n > 0 {
					log.debugf("metadata: inbound peer gave +%d pex", pex_n)
				}
				peer.peer_session_destroy(&ps, allocator)
			}
		}

		if next >= len(endpoints) {
			if listen_sock == 0 {
				break
			}
			continue
		}

		ep := endpoints[next]
		next += 1
		tried += 1
		ep_s := net.endpoint_to_string(ep, context.temp_allocator)
		log.debugf("metadata: dialing %s (%d/%d)", ep_s, tried, MAX_METADATA_PEERS)

		ps, raw, pex, err := peer.connect_session_pex(
			ep,
			local,
			client.listen_port,
			true,
			want_hash,
			METADATA_DIAL_TIMEOUT,
			allocator,
		)
		if err.kind != .None {
			log.debugf("metadata: dial %s failed: %s", ep_s, err.message)
			if err.message != "" {
				delete(err.message, allocator)
			}
			peer.peer_session_destroy(&ps, allocator)
			continue
		}
		client_name := ps.extended.client if ps.got_extended else ""
		msize := ps.extended.metadata_size if ps.got_extended else i64(0)
		log.debugf("metadata: connected %s client=%q msize=%d pex=%d",
			ep_s, client_name, msize, len(pex))
		pex_n := 0
		for ep2 in pex {
			if remember_pex_peer(peers, &endpoints, ep2) {
				pex_n += 1
			}
		}
		if pex_n > 0 {
			log.infof("metadata: +%d peers from ut_pex via %s", pex_n, ep_s)
		}
		delete(pex, allocator)
		peer.peer_session_destroy(&ps, allocator)
		if len(raw) == 0 {
			continue
		}
		info, ih, ierr := metainfo.parse_info(raw, allocator)
		if ierr.kind != .None {
			delete(raw, allocator)
			log.debugf("metadata: parse failed from %s", ep_s)
			continue
		}
		if ih != tor.magnet.info_hash {
			delete(raw, allocator)
			metainfo.info_destroy(&info, allocator)
			log.warnf("metadata: infohash mismatch from %s", ep_s)
			continue
		}
		tor.meta.info = info
		tor.meta.info_hash = ih
		tor.meta.info_raw = raw // take ownership
		tor.has_meta = true
		log.infof("metadata: got info name=%q length=%d from %s",
			info.name, metainfo.total_length(info), ep_s)
		return {}
	}
	log.warnf("metadata: failed after contacting %d peers (queue=%d)", tried, len(endpoints))
	return session_fail(.Invalid, "could not fetch torrent metadata from peers", allocator)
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
		msg := storage.error_string(serr)
		if serr.message != "" {
			delete(serr.message, allocator)
		}
		return {}, session_fail(.Invalid, msg, allocator)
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

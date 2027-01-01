#!/bin/sh
set -e
cd "$(dirname "$0")"

export PATH="/opt/homebrew/bin:/usr/local/bin:${PATH:-}"

mkdir -p build

case "${1:-}" in
test)
	shift
	for pkg in bencode metainfo tracker storage peer session api; do
		odin test "src/$pkg" \
			-out:"build/unit_${pkg}" \
			-collection:avalanche=src \
			-collection:deps=vendor \
			"$@"
	done
	odin build tools/bencode_smoke \
		-out:build/bencode_smoke \
		-collection:avalanche=src \
		-collection:deps=vendor \
		"$@"
	./build/bencode_smoke
	;;
*)
	odin build src/app \
		-out:avalanched \
		-collection:avalanche=src \
		-collection:deps=vendor \
		"$@"
	;;
esac

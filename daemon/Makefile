ODIN      ?= odin
ODINFLAGS ?=

COLLECTIONS := -collection:avalanche=src -collection:deps=vendor
TEST_PKGS   := bencode metainfo tracker storage peer session api
UNIT_TESTS  := $(TEST_PKGS:%=test-%)

.PHONY: build avalanched test $(UNIT_TESTS) smoke check clean

build: avalanched

avalanched:
	$(ODIN) build src/app $(COLLECTIONS) -out:avalanched $(ODINFLAGS)

test: $(UNIT_TESTS) smoke

# One package: make test-peer
$(UNIT_TESTS): test-%: | build-dir
	$(ODIN) test src/$* $(COLLECTIONS) -out:build/unit_$* $(ODINFLAGS)

smoke: | build-dir
	$(ODIN) build tools/bencode_smoke $(COLLECTIONS) -out:build/bencode_smoke $(ODINFLAGS)
	./build/bencode_smoke

check:
	$(ODIN) check src/app $(COLLECTIONS) $(ODINFLAGS)

.PHONY: build-dir
build-dir:
	@mkdir -p build

# Leaves downloads/ and its resume state alone.
clean:
	rm -rf build avalanched

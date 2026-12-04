# Musyawarah build shortcuts. Variables can be overridden: make sweep SEEDS=100000 BUG=forget-vote
CARGO      ?= cargo
SEEDS      ?= 10000
START      ?= 0
BUG        ?= none
SEED       ?= 42
JOBS       ?=
# cluster size for sweep, hunt and rates; 5 is the default shape (the one the replay page loads)
NODES      ?= 5
# sizes sweep-shapes runs, each over SEEDS seeds. 1 catches a node that never
# elects itself alone, 4 a quorum rule that counts half as a majority (split
# brain), 3 the smallest real majority; 5 alone shows none of these
SHAPES     ?= 1 3 4 5
PORT       ?= 3390
# hunt's seed limit in CI. The narrowest bug is forget-vote (first seed 5, about
# 1 seed in 37, make rates); commit-old-term, once 1 in 2,000, now trips the
# Figure 8 check on 1 seed in 4. hunt stops at the first catch, so the generous
# limit costs nothing and keeps the gate stable when the random stream shifts
CI_HUNT_SEEDS ?= 30000

TARGET_DIR := $(or $(CARGO_TARGET_DIR),target)
CLI        := $(TARGET_DIR)/release/musyawarah
WASM_TRIPLE := wasm32-unknown-unknown
WASM_BUILT := $(TARGET_DIR)/$(WASM_TRIPLE)/release/musyawarah_wasm.wasm
WASM_OUT   := web/musyawarah.wasm
TRACE_OUT  := web/sample-trace.json
# symbols = drop the wasm name section too (Cargo's default keeps it)
WASM_STRIP ?= symbols
WASM_OPT_FLAGS ?= -Oz --strip-debug --strip-producers
JOBS_FLAG  := $(if $(JOBS),--jobs $(JOBS))
NODES_FLAG := $(if $(filter-out 5,$(NODES)),--nodes $(NODES))

.PHONY: test lint cli sweep sweep-shapes hunt rates wasm determinism serve trace ci clean

test:
	$(CARGO) test --workspace --release

lint:
	$(CARGO) fmt --all -- --check
	@if $(CARGO) clippy --version >/dev/null 2>&1; then \
		echo "$(CARGO) clippy --workspace --all-targets -- -D warnings"; \
		$(CARGO) clippy --workspace --all-targets -- -D warnings; \
	else \
		echo "clippy not installed, skipping"; \
	fi

cli:
	$(CARGO) build --release -p musyawarah-cli

sweep: cli
	$(CLI) sweep --start $(START) --seeds $(SEEDS) --bug $(BUG) $(NODES_FLAG) $(JOBS_FLAG)

# the same sweep at every cluster size in SHAPES; stops at the first that fails
sweep-shapes: cli
	@set -e; for n in $(SHAPES); do \
		echo "== $$n nodes"; \
		$(MAKE) --no-print-directory sweep NODES=$$n; \
	done

# exits non-zero unless every known bug is caught within SEEDS seeds
hunt: cli
	$(CLI) hunt --seeds $(SEEDS) $(NODES_FLAG) $(JOBS_FLAG)

# per-bug detection rate over START..START+SEEDS, and the odds a clean sweep misses it
rates: cli
	$(CLI) rates --start $(START) --seeds $(SEEDS) $(NODES_FLAG) $(JOBS_FLAG)

wasm:
	CARGO_PROFILE_RELEASE_STRIP=$(WASM_STRIP) \
		$(CARGO) build --release -p musyawarah-wasm --target $(WASM_TRIPLE)
	@mkdir -p $(dir $(WASM_OUT))
	@if command -v wasm-opt >/dev/null 2>&1; then \
		echo "wasm-opt $(WASM_OPT_FLAGS)"; \
		wasm-opt $(WASM_OPT_FLAGS) $(WASM_BUILT) -o $(WASM_OUT) || cp $(WASM_BUILT) $(WASM_OUT); \
	else \
		cp $(WASM_BUILT) $(WASM_OUT); \
	fi
	@raw=$$(wc -c < $(WASM_OUT)); gz=$$(gzip -9c $(WASM_OUT) | wc -c); \
		awk -v r="$$raw" -v g="$$gz" 'BEGIN { printf "$(WASM_OUT): %.1f KB (%.1f KB gzipped)\n", r/1024, g/1024 }'

# same seed, byte-identical trace natively and in wasm (needs node)
determinism: cli wasm
	node scripts/check-determinism.mjs --cli $(CLI) --wasm $(WASM_OUT)

serve: wasm
	python3 -m http.server $(PORT) --directory web

# replay exits 1 when the seed hits a violation; the trace is still wanted then
trace: cli
	@rm -f $(TRACE_OUT)
	$(CLI) replay --seed $(SEED) --bug $(BUG) --trace $(TRACE_OUT) || test -s $(TRACE_OUT)

# same gates as .github/workflows/ci.yml
ci: lint test
	$(MAKE) sweep-shapes SEEDS=10000 BUG=none
	$(MAKE) hunt SEEDS=$(CI_HUNT_SEEDS)
	$(MAKE) determinism

clean:
	$(CARGO) clean
	rm -f $(WASM_OUT)

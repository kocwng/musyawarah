# Musyawarah build shortcuts. Variables can be overridden: make sweep SEEDS=100000 BUG=forget-vote
CARGO      ?= cargo
SEEDS      ?= 10000
START      ?= 0
BUG        ?= none
SEED       ?= 42
JOBS       ?=
PORT       ?= 3390
# hunt's seed limit in CI: commit-old-term first fails at seed 647, but only about
# 1 seed in 2,000 catches it (5 in 10,000, make rates), so a 10,000-seed limit
# misses it with odds near 1 in 150 whenever the random stream shifts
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

.PHONY: test lint cli sweep hunt rates wasm determinism serve trace ci clean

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
	$(CLI) sweep --start $(START) --seeds $(SEEDS) --bug $(BUG) $(JOBS_FLAG)

# exits non-zero unless every known bug is caught within SEEDS seeds
hunt: cli
	$(CLI) hunt --seeds $(SEEDS) $(JOBS_FLAG)

# per-bug detection rate over START..START+SEEDS, and the odds a clean sweep misses it
rates: cli
	$(CLI) rates --start $(START) --seeds $(SEEDS) $(JOBS_FLAG)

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
	$(MAKE) sweep SEEDS=10000 BUG=none
	$(MAKE) hunt SEEDS=$(CI_HUNT_SEEDS)
	$(MAKE) determinism

clean:
	$(CARGO) clean
	rm -f $(WASM_OUT)

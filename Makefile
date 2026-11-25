# Serve the mkdocs site locally with live reload.
IMAGE  := squidfunk/mkdocs-material
PORT   := 8000
ENGINE := $(shell command -v docker 2>/dev/null || command -v podman 2>/dev/null)

ROUNDS ?= 8

.PHONY: help docs bench bench-compare

help: ## Show available targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t/'

docs: ## Serve the docs at http://127.0.0.1:8000 (live reload; Ctrl-C to stop)
	@echo "Docs: http://127.0.0.1:$(PORT)"
ifneq ($(ENGINE),)
	@$(ENGINE) run --rm -it -p 127.0.0.1:$(PORT):8000 -v "$(CURDIR):/docs" $(IMAGE) serve --dev-addr 0.0.0.0:8000
else ifneq ($(shell command -v mkdocs 2>/dev/null),)
	@mkdocs serve --dev-addr 127.0.0.1:$(PORT)
else
	@echo "error: need docker or podman (or mkdocs with mkdocs-material on PATH) to serve the docs" >&2; exit 1
endif

# fsync-bound benchmarks (append, truncate, compact) are only comparable within
# one interleaved run on one machine: numbers from another time or machine say
# nothing. The target platform is Linux.
bench: ## Run the benchmarks once (fsync-bound ones are noisy; compare only via bench-compare)
	@go test -run '^$$' -bench . -benchmem .

bench-compare: ## Interleaved A/B benchmarks of BASE=<rev> vs the working tree, via benchstat (ROUNDS=8; keep the machine idle)
ifndef BASE
	@echo "usage: make bench-compare BASE=<rev> [ROUNDS=8]" >&2; exit 1
else
	@scripts/bench-compare.sh "$(BASE)" "$(ROUNDS)"
endif

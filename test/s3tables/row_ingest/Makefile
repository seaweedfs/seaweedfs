WEED := ./weed
VOLUME := ./weed-volume
PYTHON ?= python3
CARGO_PROFILE ?= release
CARGO_TARGET_DIR ?= $(abspath ../../../seaweed-volume/target)
override CARGO_TARGET_DIR := $(abspath $(CARGO_TARGET_DIR))
CARGO_OUTPUT := $(CARGO_TARGET_DIR)/$(if $(filter dev,$(CARGO_PROFILE)),debug,$(CARGO_PROFILE))
DUCKDB_EXTENSION_DIRECTORY ?= $(abspath .duckdb-extensions)
export CARGO_TARGET_DIR DUCKDB_EXTENSION_DIRECTORY PYTHON

.PHONY: all test build deps duckdb-extensions clean FORCE

all: test

$(WEED): FORCE
	go build -o $(WEED) ../../../weed

# 4-byte offsets, as the Go weed binary uses by default.
$(VOLUME): FORCE
	cargo build --locked --profile $(CARGO_PROFILE) --no-default-features --manifest-path ../../../seaweed-volume/Cargo.toml --bin weed-volume
	cp $(CARGO_OUTPUT)/weed-volume $(VOLUME)

FORCE:

build: $(WEED) $(VOLUME)

deps:
	$(PYTHON) -m pip install -r requirements.txt

# Installs the DuckDB extensions ahead, so the suite reads tables without network access.
duckdb-extensions:
	$(PYTHON) -c "import duckdb; con = duckdb.connect(); con.execute(\"SET extension_directory = '$(DUCKDB_EXTENSION_DIRECTORY)'\"); [con.execute(f'INSTALL {e}') for e in ('httpfs', 'avro', 'iceberg')]"

test: build duckdb-extensions
	./run_test.sh

clean:
	rm -rf $(WEED) $(VOLUME) .duckdb-extensions

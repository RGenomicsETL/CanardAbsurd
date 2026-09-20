R ?= R
RSCRIPT ?= Rscript

.PHONY: document install test build check quack logo readme site docs benchmark contention

document:
	$(RSCRIPT) --vanilla -e 'roxygen2::roxygenise()'

install:
	mkdir -p artifacts/library
	$(R) CMD INSTALL --library=artifacts/library .

quack:
	$(RSCRIPT) --vanilla tools/install-extensions.R

logo:
	R_LIBS="$(CURDIR)/artifacts/library$${R_LIBS:+:$$R_LIBS}" $(RSCRIPT) --vanilla tools/render-logo.R

readme: install
	R_LIBS="$(CURDIR)/artifacts/library$${R_LIBS:+:$$R_LIBS}" $(RSCRIPT) --vanilla tools/render-readme.R

site: install
	R_LIBS="$(CURDIR)/artifacts/library$${R_LIBS:+:$$R_LIBS}" $(RSCRIPT) --vanilla tools/build-site.R

docs: readme site

test: install
	R_LIBS="$(CURDIR)/artifacts/library$${R_LIBS:+:$$R_LIBS}" CANARDABSURD_REQUIRE_QUACK=true $(RSCRIPT) --vanilla -e 'library(CanardAbsurd); tinytest::test_package("CanardAbsurd")'

build:
	mkdir -p artifacts/source/CanardAbsurd
	rsync -a --delete --exclude=/artifacts --exclude=/.git --exclude=/.pi ./ artifacts/source/CanardAbsurd/
	cd artifacts && $(R) CMD build source/CanardAbsurd

check: build
	cd artifacts && CANARDABSURD_REQUIRE_QUACK=true $(R) CMD check --no-manual CanardAbsurd_*.tar.gz

BENCHMARK_TRANSPORT ?= quack

benchmark: install
	mkdir -p artifacts/benchmarks
	R_LIBS="$(CURDIR)/artifacts/library$${R_LIBS:+:$$R_LIBS}" $(RSCRIPT) --vanilla tools/benchmark.R $(BENCHMARK_TRANSPORT) artifacts/benchmarks/$(BENCHMARK_TRANSPORT).csv

# Claim contention against worker count. CONTENTION_WORKERS caps the sweep.
CONTENTION_WORKERS ?= 64
CONTENTION_TASKS ?= 40
contention: install
	mkdir -p artifacts/contention
	R_LIBS="$(CURDIR)/artifacts/library$${R_LIBS:+:$$R_LIBS}" $(RSCRIPT) --vanilla tools/contention.R artifacts/contention/sweep.csv $(CONTENTION_WORKERS) $(CONTENTION_TASKS)

# lg: top-level build
#
#   make                 build/lgd, which links build/liblg-core.a
#   make release         the same with LTO, in build-lto/
#   make deps-update     check upstream vendored pins (opt-in network access)
#   make deps-audit      collect release-time advisories (opt-in network access)
#   make check           C tests, jsb, docs, UI logic, static checks
#   make check-http      the black-box HTTP suite against build/lgd
#   make sanitize        the C tests under ASan and UBSan
#   make verify          every gate (tools/verify.sh)
#   make quick, changed  rerun only what an edit can affect
#
# Switches: LTO=1, DOCS=0, UI=0, ENCRYPT=monocypher|openssl|sodium|none, WERROR= (see below).
# Keep this file working with GNU make 3.81, the version macOS ships: no $(file), undefine,
# private, != or ::=, and pattern rules match in the order they are written, not by stem length.

# The LMDB build-copy rule appears before all; do not let it become the default goal.
.DEFAULT_GOAL := all

# ---- Configuration ------------------------------------------------------------------------------

CC     ?= cc
# Match Zig's archiver to its compiler, including when zig is given by path.
# A caller's make AR=... still wins over this ordinary assignment.
ifeq ($(notdir $(firstword $(CC))),zig)
ifeq ($(word 2,$(CC)),cc)
AR = $(firstword $(CC)) ar
endif
endif
# Host tools must run here even when CC cross-compiles.
HOSTCC ?= cc
CFLAGS ?= -O2 -g
# C99 isfinite() can call libm on BSD. Keep this after objects and archives at link time.
MATH_LIBS ?= -lm

# A warning fails the compile, so every object that exists was built clean (make verify relies on
# it). `make WERROR=` builds through warnings, for a compiler newer than the code.
WERROR ?= -Werror
WARN   ?= -Wall -Wextra $(WERROR)

# LTO is off by default because it makes builds slow; `make release` (or LTO=1) turns it on. LTO
# builds go in build-lto/, so that they and build/ never invalidate each other: `make LTO=1
# check-http` tests the LTO binary. GCC takes -flto=auto, clang plain -flto.
LTO     ?= 0
LTO_DIR  = build-lto
ifeq ($(LTO),1)
  LTOFLAG = $(if $(findstring clang,$(shell $(CC) --version 2>/dev/null)),-flto,-flto=auto)
  override CFLAGS += $(LTOFLAG)
  B = $(LTO_DIR)
  # LTO objects hold bytecode, not symbols; plain ar writes an archive with an empty index
  # ("plugin needed to handle lto object") and every archive member fails to link. The compiler's
  # wrapper loads the plugin. Zig's own `zig ar` (above) already copes; a caller's AR= still wins.
  ifneq ($(notdir $(firstword $(CC))),zig)
    AR = $(if $(findstring clang,$(shell $(CC) --version 2>/dev/null)),llvm-ar,gcc-ar)
  endif
else
  B = build
endif

LMDB = third_party/lmdb
XXHASH = third_party/xxhash

# Keep the pinned header unchanged. GCC's AArch64 NEON load assumes 16-byte
# alignment for arbitrary input; generate a copy using xxHash's safe load.
$(B)/xxhash.h: $(XXHASH)/xxhash.h patches/xxhash-gcc-aarch64-unaligned.patch | $(B)
	rm -f $@.tmp
	patch -s -F 0 -o $@.tmp $< patches/xxhash-gcc-aarch64-unaligned.patch && mv $@.tmp $@


# Keep the vendored LMDB untouched: patch a build-only copy under the
# OpenLDAP license. The copy enables the OFD backend only when compiling for
# macOS; on other targets the OFD additions are inactive.
MDB_SRC = $(B)/mdb-ofd.c
MDB_INC = -I$(LMDB) -Ipatches
$(B)/mdb-ofd.c: $(LMDB)/mdb.c patches/lmdb-macos-ofd.patch | $(B)
	rm -f $@.tmp
	patch -s -F 0 -o $@.tmp $< patches/lmdb-macos-ofd.patch && mv $@.tmp $@

# Deflate (HTTP's gzip and deflate encodings, and the core's compressed values) is the vendored
# miniz, through core/zc.c; only its stream API is compiled in.
MINIZ     = third_party/miniz
MINIZ_DEF = -DMINIZ_NO_ARCHIVE_APIS -DMINIZ_NO_STDIO -DMINIZ_NO_TIME -DMINIZ_NO_ZLIB_COMPATIBLE_NAMES
# what a program outside the core library links to have it (with $(INC_zc) on its compile line)
ZC_SRC    = core/zc.c $(MINIZ)/miniz.c

# ENCRYPT picks the cipher (crypto/*.c) linked into lgd: the default for --key-file, and what
# --crypto-module builtin names. monocypher is vendored; openssl and sodium need their library;
# none leaves encryption out. lgd loads any other cipher from a shared object at run time
# (make crypto-plugins).
ENCRYPT ?= monocypher
ifneq ($(ENCRYPT),none)
  CRYPTO_SRC  = crypto/$(ENCRYPT).c $(if $(filter monocypher,$(ENCRYPT)),third_party/monocypher/monocypher.c)
  CRYPTO_DEF  = -DLGD_CRYPTO_BUILTIN -Dlg_crypto_open=lg_crypto_builtin_open
  CRYPTO_LIBS = $(if $(filter sodium,$(ENCRYPT)),-lsodium,$(if $(filter openssl,$(ENCRYPT)),-lcrypto))
endif

# DOCS=0 leaves out the embedded /openapi.json and the interactive /docs/ page.
DOCS ?= 1
ifeq ($(DOCS),1)
  DOCS_DEF = -DLG_DOCS
  DOCS_C   = $(B)/docs_assets.c
endif

# UI=0 leaves out the embedded pages at /inspect/, /admin/ and /audit/, and their files under /ui/.
UI ?= 1
ifeq ($(UI),1)
  UI_DEF = -DLG_UI
  UI_C   = $(B)/ui_assets.c
endif

# Include paths are scoped, so that the compiler enforces the layers:
#   INC           what everything sees: core/ and jsb
#   INC_<name>    what one core object adds: only db_lmdb.c sees LMDB (behind the db_be.h seam),
#                 only hash.c sees xxhash
#   WEB_INC       what the web layer adds
# lgd and the monocypher plugin also see monocypher; the C tests may look under the seam. These
# are plain variables because target-specific ones reach a target's prerequisites too.
INC         = -Icore -Ithird_party/jsb
INC_db_lmdb = -I$(LMDB)
INC_hash    = -I$(B) -Ithird_party/xxhash
INC_zc      = -I$(MINIZ) $(MINIZ_DEF)
WEB_INC     = -Isyncd -Iserver

# The one compile line for first-party C. Rules that make objects add -MMD -MP.
CCX = $(CC) -std=gnu99 $(CFLAGS) $(WARN) $(INC) -pthread

# ---- Basics -------------------------------------------------------------------------------------

.PHONY: all FORCE
all: $(B)/lgd
FORCE:

$(B):
	mkdir -p $@

# $(B)/NAME.stamp holds the value of the variable NAME and is rewritten only when that changes, so a
# rule that depends on it reruns exactly then (a switch flips, a file joins or leaves a list).
$(B)/%.stamp: FORCE | $(B)
	@echo '$($*)' | cmp -s - $@ || echo '$($*)' > $@

# Everything compiled depends on CC_FLAGS: the compiler, its version, each lane's compile line and shared link libraries.
# Apple clang also reads MACOSX_DEPLOYMENT_TARGET and SDKROOT from the environment; changing
# either must rebuild the objects and executable, not reuse a binary for the previous target.
CC_VERSION := $(shell $(CC) --version 2>/dev/null | head -n 1)
CC_FLAGS    = $(CC_VERSION) | $(HOSTCC) | $(AR) | $(CCX) | $(SAN_CC) | $(fi_CC) | $(san-fi_CC) \
              | $(TEST_LMDB_DEF) | $(LMDB_WARN) | $(MDB_INC) | $(MATH_LIBS) \
              | MACOSX_DEPLOYMENT_TARGET=$(MACOSX_DEPLOYMENT_TARGET) | SDKROOT=$(SDKROOT)
FLAGS_STAMP = $(B)/CC_FLAGS.stamp

# Cross-builds using another compiler can still select their target archiver with AR=.
ARCHIVE = rm -f $@ && $(AR) rcs $@ $^

# ---- The core library ---------------------------------------------------------------------------
# liblg-core.a is the whole core, static, with the vendored LMDB and jsb: lgd links
# it. It is not installed, and there is no shared library.

CORE_NAMES = db db_lmdb db_ns lg hash valcmp value derive merge keys ingest roles clone delta \
             regex lgql lgql_match flow task task_ops audit change splice dump export import index names prov \
             usage store wait req job jsb lg_ctx lg_error crypto osal zc detail miniz mdb midl
CORE_OBJ   = $(addprefix $(B)/,$(addsuffix .o,$(CORE_NAMES)))

$(B)/%.o: core/%.c $(FLAGS_STAMP) | $(B)
	$(CCX) $(INC_$*) -MMD -MP -c $< -o $@

$(B)/jsb.o: third_party/jsb/jsb.c $(FLAGS_STAMP) | $(B)
	$(CCX) -MMD -MP -c $< -o $@

$(B)/miniz.o: $(MINIZ)/miniz.c $(FLAGS_STAMP) | $(B)
	$(CCX) $(MINIZ_DEF) -MMD -MP -c $< -o $@

# The vendored LMDB is not ours to change, so what a platform deprecates in it (sprintf on macOS)
# must not warn.
LMDB_WARN = -Wno-deprecated-declarations
LMDB_CC   = $(CC) $(CFLAGS) $(LMDB_WARN) -pthread $(MDB_INC)

$(B)/mdb.o: $(MDB_SRC) $(FLAGS_STAMP) patches/lmdb_ofd.h | $(B)
	$(LMDB_CC) -c $< -o $@

$(B)/%.o: $(LMDB)/%.c $(FLAGS_STAMP) | $(B)
	$(LMDB_CC) -c $< -o $@

$(B)/liblg-core.a: $(CORE_OBJ)
	$(ARCHIVE)

# The tests never wait for the disk, which no test can observe (durability takes a power cut).
# Every LMDB they link writes its meta pages without O_DSYNC: the lanes' (below), and test_mdb.o,
# which liblg-core-test.a has in place of lgd's mdb.o. The tests also link NOSYNC, which makes
# fdatasync, fsync and fcntl(F_FULLFSYNC) return at once.
TEST_LMDB_DEF = -DMDB_DSYNC=0

$(B)/test_mdb.o: $(MDB_SRC) patches/lmdb_ofd.h $(FLAGS_STAMP) | $(B)
	$(LMDB_CC) $(TEST_LMDB_DEF) -c $< -o $@

$(B)/liblg-core-test.a: $(filter-out $(B)/mdb.o,$(CORE_OBJ)) $(B)/test_mdb.o
	$(ARCHIVE)

# ---- Build lanes --------------------------------------------------------------------------------
# Each lane compiles core/ into $(B)/<lane>/ with its own flags, and archives it as
# $(B)/liblg-core-<lane>.a for the tests to link:
#   fi      -DLG_FAULT_INJECT, for the FI_TESTS
#   san     ASan and UBSan, without the vendored LMDB: that is built plain, once (SAN_LMDB),
#           because UBSan flags a memcpy of a NULL pointer in mdb_cursor_put
#   san-fi  san with fault injection
# The sanitizer lanes checkpoint every 64 splices and import in 64 KiB chunks (4096 and 1 MiB in
# the real build): they cross the same boundaries with far less data under ASan, and make check
# still runs the real values.

LANES = fi san san-fi

SAN    = -fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer
# Opt-in runtime prefix for sanitized tests (FreeBSD GCC ASan needs ASLR disabled per process).
# Keep it off the compile/link line and off plain tests and servers.
SAN_RUN ?=
SAN_CC = $(CC) -std=gnu99 -O1 -g -DSPLICE_CKPT_N=64 -DLG_IMPORT_CHUNK=65536u \
         $(SAN) $(WARN) $(INC) -pthread

fi_CC        = $(CCX) -DLG_FAULT_INJECT
san_CC       = $(SAN_CC)
san-fi_CC    = $(SAN_CC) -DLG_FAULT_INJECT

fi_NAMES     = $(CORE_NAMES)
san_NAMES    = $(filter-out mdb midl,$(CORE_NAMES))
san-fi_NAMES = $(san_NAMES)

# $(1) is the lane
define lane
$(1)_OBJ = $(addprefix $(B)/$(1)/,$(addsuffix .o,$($(1)_NAMES)))

$(B)/$(1):
	mkdir -p $$@

$(B)/$(1)/%.o: core/%.c $(FLAGS_STAMP) | $(B)/$(1)
	$$($(1)_CC) $$(INC_$$*) -MMD -MP -c $$< -o $$@

$(B)/$(1)/jsb.o: third_party/jsb/jsb.c $(FLAGS_STAMP) | $(B)/$(1)
	$$($(1)_CC) -MMD -MP -c $$< -o $$@

$(B)/$(1)/miniz.o: $(MINIZ)/miniz.c $(FLAGS_STAMP) | $(B)/$(1)
	$$($(1)_CC) $(MINIZ_DEF) -MMD -MP -c $$< -o $$@

$(B)/liblg-core-$(1).a: $$($(1)_OBJ)
	$$(ARCHIVE)
endef
$(foreach l,$(LANES),$(eval $(call lane,$(l))))
# hash.c includes the generated header in every lane, including the globals check.
$(B)/hash.o $(foreach l,$(LANES),$(B)/$(l)/hash.o) $(B)/globals/hash.o: $(B)/xxhash.h


$(B)/fi/mdb.o: $(MDB_SRC) patches/lmdb_ofd.h $(FLAGS_STAMP) | $(B)/fi
	$(LMDB_CC) $(TEST_LMDB_DEF) -c $< -o $@

$(B)/fi/%.o: $(LMDB)/%.c $(FLAGS_STAMP) | $(B)/fi
	$(LMDB_CC) $(TEST_LMDB_DEF) -c $< -o $@

SAN_LMDB = $(B)/san_mdb.o $(B)/san_midl.o
$(B)/san_mdb.o: $(MDB_SRC) patches/lmdb_ofd.h $(FLAGS_STAMP) | $(B)
	$(CC) -std=gnu99 -O1 -g $(LMDB_WARN) $(TEST_LMDB_DEF) -pthread $(MDB_INC) -c $< -o $@

$(B)/san_%.o: $(LMDB)/%.c $(FLAGS_STAMP) | $(B)
	$(CC) -std=gnu99 -O1 -g $(LMDB_WARN) $(TEST_LMDB_DEF) -pthread -I$(LMDB) -c $< -o $@

# header dependencies, so that editing a header rebuilds what includes it
-include $(wildcard $(B)/*.d) $(foreach l,$(LANES),$(wildcard $(B)/$(l)/*.d))

# ---- lgd ----------------------------------------------------------------------------------------

# the generic HTTP server (layer 1) and the glue: standalone, no dependency on the core
GLUE_SRC = glue/glue.c glue/json.c glue/params.c server/http.c

# The headers of core/ that glue, syncd, lgd and server may include (check-layers compiles them
# against only this set). A new header stays out until it is added here.
WEB_HDRS = $(addprefix core/,ascii.h osal.h lg_ctx.h lg_error.h crypto.h lg.h keys.h jbuf.h zc.h \
             value.h job.h flow.h store.h req.h clone.h lgql.h jwalk.h jwrite.h arr.h) \
           third_party/jsb/jsb.h

LGD_SRC  = lgd/main.c lgd/cipher.c $(CRYPTO_SRC) $(GLUE_SRC) syncd/syncd.c \
           $(DOCS_C) $(UI_C) $(B)/site_assets.c
LGD_HDRS = $(wildcard glue/*.h server/*.h lgd/*.h core/*.h) syncd/syncd.h
LGD_DEF  = -DLG_LTO=$(LTO) $(CRYPTO_DEF) $(DOCS_DEF) $(UI_DEF)
LGD_INC  = $(WEB_INC) -Iglue -Ilgd -Ithird_party/monocypher

# OpenBSD has dlopen in libc and no separate libdl. Link-test the compiler
# target; other toolchains still get -ldl when they require it.
DL_LIBS ?= $(shell CC="$(CC)" tools/check_dlopen.sh)

# the switches only lgd uses, so that flipping one does not rebuild the core
LGD_CONFIG = DOCS=$(DOCS) UI=$(UI) ENCRYPT=$(ENCRYPT)

$(B)/lgd: $(LGD_SRC) $(LGD_HDRS) $(B)/liblg-core.a \
          $(B)/LGD_CONFIG.stamp $(FLAGS_STAMP) | $(B)
	$(CCX) $(LGD_DEF) $(LGD_INC) $(LGD_SRC) $(B)/liblg-core.a $(CRYPTO_LIBS) $(DL_LIBS) $(MATH_LIBS) -o $@

# optimized build: LTO on, makes build-lto/lgd (test it with `make LTO=1 check-http`)
.PHONY: release
release:
	$(MAKE) LTO=1 $(LTO_DIR)/lgd

PREFIX ?= /usr/local

.PHONY: install
install: $(B)/lgd
	install -d $(DESTDIR)$(PREFIX)/bin
	install -m 755 $(B)/lgd $(DESTDIR)$(PREFIX)/bin/lgd

# ---- Embedded files -----------------------------------------------------------------------------
# tools/embed.c compiles files into C. It runs on the build host, so it is built with HOSTCC when
# cross-compiling. No network, no external generators.

$(B)/embed: tools/embed.c $(FLAGS_STAMP) | $(B)
	$(HOSTCC) -std=gnu99 -O1 $(WARN) $< -o $@

HTML = "text/html; charset=utf-8"
JS   = "application/javascript; charset=utf-8"
CSS  = "text/css; charset=utf-8"
JSON = "application/json"
PNG  = "image/png"

SWAGGER    = third_party/swagger-ui
DOCS_FILES = docs/openapi.json docs/ui/index.html docs/ui/swagger-initializer.js \
             $(SWAGGER)/swagger-ui-bundle.js.gz $(SWAGGER)/swagger-ui.css.gz

$(B)/docs_assets.c: $(B)/embed $(DOCS_FILES)
	$(B)/embed lg_docs $@ \
	     /openapi.json                docs/openapi.json                  $(JSON) \
	     /docs/                       docs/ui/index.html                 $(HTML) \
	     /docs/swagger-initializer.js docs/ui/swagger-initializer.js     $(JS) \
	  -z /docs/swagger-ui-bundle.js   $(SWAGGER)/swagger-ui-bundle.js.gz $(JS) \
	  -z /docs/swagger-ui.css         $(SWAGGER)/swagger-ui.css.gz       $(CSS)

# Every ui/*.js is served. The list is also a stamp, so adding or removing a file regenerates
# ui_assets.c.
UI_JS    = $(notdir $(wildcard ui/*.js))
UI_FILES = ui/inspect.html ui/admin.html ui/audit.html ui/style.css $(addprefix ui/,$(UI_JS))

$(B)/ui_assets.c: $(B)/embed $(B)/UI_FILES.stamp $(UI_FILES) | $(B)
	$(B)/embed lg_ui $@ \
	  /inspect/     ui/inspect.html $(HTML) \
	  /admin/       ui/admin.html   $(HTML) \
	  /audit/       ui/audit.html   $(HTML) \
	  /ui/style.css ui/style.css    $(CSS) \
	  $(foreach f,$(UI_JS),/ui/$(f) ui/$(f) $(JS) )

# the favicon, ui/lemon.png: always embedded, whatever DOCS and UI say (UI=0 leaves out the pages and
# /ui/, not the favicon)
$(B)/site_assets.c: $(B)/embed ui/lemon.png
	$(B)/embed lg_site $@ -c "public, max-age=86400" /favicon.ico ui/lemon.png $(PNG)

# ---- Cipher plugins -----------------------------------------------------------------------------
# One shared object per backend, for --crypto-module; each needs its library and headers. The tests
# use the ones the target compiler can link, and monocypher.so, which is there only to check that it
# reads what the linked-in monocypher wrote. HAVE_* may be overridden explicitly.

CRYPTO_PLUGINS = $(B)/cipher/openssl.so $(B)/cipher/sodium.so

ifeq ($(origin HAVE_OPENSSL),undefined)
  HAVE_OPENSSL := $(shell CC="$(CC)" tools/check_target_lib.sh openssl)
endif
ifeq ($(origin HAVE_SODIUM),undefined)
  HAVE_SODIUM := $(shell CC="$(CC)" tools/check_target_lib.sh sodium)
endif
TEST_PLUGINS  = $(if $(filter 1,$(HAVE_OPENSSL)),$(B)/cipher/openssl.so) \
                $(if $(filter 1,$(HAVE_SODIUM)),$(B)/cipher/sodium.so) \
                $(B)/cipher/monocypher.so

openssl_LIBS   = -lcrypto
sodium_LIBS    = -lsodium
monocypher_SRC = third_party/monocypher/monocypher.c
monocypher_INC = -Ithird_party/monocypher

.PHONY: crypto-plugins
crypto-plugins: $(CRYPTO_PLUGINS)

$(B)/cipher:
	mkdir -p $@

$(B)/cipher/%.so: crypto/%.c core/crypto.h $(FLAGS_STAMP) | $(B)/cipher
	$(CC) -std=gnu99 $(CFLAGS) $(WARN) -fPIC -shared $(INC) $($*_INC) $< $($*_SRC) $($*_LIBS) -o $@

$(B)/cipher/monocypher.so: third_party/monocypher/monocypher.c third_party/monocypher/monocypher.h

# A stock LMDB opener exercises the lock-format guard while an OFD opener is alive.
$(B)/mac_stock_probe: tests/server/mac_stock_probe.c $(LMDB)/mdb.c $(LMDB)/midl.c $(FLAGS_STAMP) | $(B)
	$(CC) -std=gnu99 $(CFLAGS) $(LMDB_WARN) -pthread -I$(LMDB) $< $(LMDB)/mdb.c $(LMDB)/midl.c -o $@

# macOS-only recovery regression (standalone so the core tests do not depend on lgd).
$(B)/mac_recovery: tests/server/mac_recovery.c patches/lmdb_ofd.h $(B)/mac_stock_probe $(B)/liblg-core-test.a $(FLAGS_STAMP) | $(B)
	$(CCX) -DMDB_STOCK_PROBE=\"$(B)/mac_stock_probe\" -I$(LMDB) -Ipatches -Itests/core tests/server/mac_recovery.c $(B)/liblg-core-test.a $(MATH_LIBS) -o $@

$(B)/san_mac_recovery: tests/server/mac_recovery.c patches/lmdb_ofd.h $(B)/mac_stock_probe $(B)/liblg-core-san.a $(SAN_LMDB) $(FLAGS_STAMP) | $(B)
	$(SAN_CC) -DMDB_STOCK_PROBE=\"$(B)/mac_stock_probe\" -I$(LMDB) -Ipatches -Itests/core tests/server/mac_recovery.c $(B)/liblg-core-san.a $(SAN_LMDB) $(MATH_LIBS) -o $@

.PHONY: run-mac_recovery san-run-mac_recovery
run-mac_recovery: $(B)/mac_recovery
	$(B)/mac_recovery
san-run-mac_recovery: $(B)/san_mac_recovery
	$(SAN_RUN) $(B)/san_mac_recovery

# Exercise the HTTP master's crash handling against real LMDB environments on macOS.
# osal, zc and miniz are in the core archive; compiling them again would duplicate symbols.
$(B)/mac_pool: tests/server/mac_pool.c server/http.c server/http.h \
               $(B)/liblg-core-test.a $(FLAGS_STAMP) | $(B)
	$(CCX) -Ilgd -Iserver -Itests/core $(INC_zc) tests/server/mac_pool.c \
		server/http.c $(B)/liblg-core-test.a $(MATH_LIBS) -o $@

.PHONY: run-mac_pool
run-mac_pool: $(B)/mac_pool
	$(B)/mac_pool
$(B)/san_mac_pool: tests/server/mac_pool.c server/http.c server/http.h \
                   $(B)/liblg-core-san.a $(SAN_LMDB) $(FLAGS_STAMP) | $(B)
	$(SAN_CC) -Ilgd -Iserver -Itests/core $(INC_zc) tests/server/mac_pool.c \
		server/http.c $(B)/liblg-core-san.a $(SAN_LMDB) $(MATH_LIBS) -o $@

.PHONY: san-run-mac_pool
san-run-mac_pool: $(B)/san_mac_pool
	$(SAN_RUN) $(B)/san_mac_pool


# ---- C tests ------------------------------------------------------------------------------------
# One binary per tests/core/NAME.c, linked against a lane's core archive. The LONG ones start first
# under make -j. The SHARDED ones run as one process per shard (tests/core/shard.h): `-s K -n N`
# runs every Nth item from K, so more shards mean shorter runs.

CORE_TESTS = crypto lgutil smoke grow boundary change derive stamp txnpos ingest mergesets splice clone \
             deletetrip delta flow claim usage uic index regex lgql stream stampseek req dump \
             export import alloc value roles keys identity lgqlkeys lgqladj lgqlops job jobrace lockdeath \
             store wait provenance errors hash valcmp zc detail
LONG       = splice import req
SHARDED    = alloc http lgqlops
SHARDS     = 0 1 2 3

# The tests built against the fault-injection lane: fault.c, whose scenarios (FAULT_SCN) each run
# as `fault -s NAME`, and openrace, which acts inside the windows of an open through a test hook.
FI_TESTS   = fault openrace
FAULT_SCN  = write mutate splice restore custom import multi-write multi-import del-node \
             del-edge del-mixed del-twice del-recreate del-new del-splice del-child del-child-undo

# the tests that run as one process each, and everything that runs, by the name after run-
UNIT_TESTS = $(CORE_TESTS) openrace gjson gparams gstatus syncd
SHARD_RUNS = $(foreach t,$(SHARDED),$(addprefix $(t)-,$(SHARDS)))
RUN_NAMES  = $(LONG) $(addprefix fault-,$(FAULT_SCN)) $(SHARD_RUNS) \
             $(filter-out $(LONG) $(SHARDED),$(UNIT_TESTS))

# every test binary of a lane
TEST_BINS  = $(CORE_TESTS) $(FI_TESTS) syncd gjson gparams gstatus http

# A test is rebuilt when a core header or a shared test helper changes.
TEST_DEPS  = $(wildcard core/*.h tests/core/*.h) $(FLAGS_STAMP)
NOSYNC     = tests/core/nosync.c

# The test lanes: plain, whose binaries are $(B)/NAME and run as run-NAME, and sanitized, whose
# binaries are $(B)/san_NAME and run as san-run-NAME. For each lane:
#   BIN      binary name prefix
#   RUN      run target prefix
#   CC       compile line
#   CORE     the core archive the tests link (and the LMDB it needs)
#   JSB      the jsb object the glue tests link
#   FI       what the FI_TESTS link, and FI_CC their compile line
#   FAULT    arguments for the fault scenarios: the sanitized lane, where they cost most, runs half
#            the trials (SAN_FAULT_ARGS), chosen so that each (call, error) pair still runs once in
#            a scenario with redo trials (-k in tests/core/fault.c)
TEST_LANES = plain sanitized

plain_BIN         =
plain_RUN         = run-
plain_CC          = $(CCX)
plain_CORE        = $(B)/liblg-core-test.a
plain_JSB         = $(B)/jsb.o
plain_FI          = $(fi_OBJ)
plain_FI_CC       = $(fi_CC)
plain_FAULT       =
plain_RUNNER      =

SAN_FAULT_ARGS    = -k 2
sanitized_BIN     = san_
sanitized_RUN     = san-run-
sanitized_CC      = $(SAN_CC)
sanitized_CORE    = $(B)/liblg-core-san.a $(SAN_LMDB)
sanitized_JSB     = $(B)/san/jsb.o
sanitized_FI      = $(B)/liblg-core-san-fi.a $(SAN_LMDB)
sanitized_FI_CC   = $(san-fi_CC)
sanitized_FAULT   = $(SAN_FAULT_ARGS)
sanitized_RUNNER  = $(SAN_RUN)

# The test binaries of lane $(1), named $(2)NAME.
define test_binaries
$(addprefix $(2),$(CORE_TESTS)): $(2)%: tests/core/%.c $(TEST_DEPS) $(NOSYNC) $($(1)_CORE) | $(B)
	$($(1)_CC) -I$(LMDB) $$< $(NOSYNC) $($(1)_CORE) $(MATH_LIBS) -o $$@

$(addprefix $(2),$(FI_TESTS)): $(2)%: tests/core/%.c $(TEST_DEPS) $(NOSYNC) $($(1)_FI) | $(B)
	$($(1)_FI_CC) -I$(LMDB) $$< $(NOSYNC) $($(1)_FI) $(MATH_LIBS) -o $$@

$(2)syncd: tests/syncd/syncd.c syncd/syncd.c syncd/syncd.h $(TEST_DEPS) $(NOSYNC) $($(1)_CORE) | $(B)
	$($(1)_CC) -I$(LMDB) $(WEB_INC) tests/syncd/syncd.c syncd/syncd.c $(NOSYNC) $($(1)_CORE) $(MATH_LIBS) -o $$@

$(2)gjson: tests/glue/json.c glue/json.c glue/json.h third_party/jsb/jsb.h $(TEST_DEPS) $($(1)_JSB) | $(B)
	$($(1)_CC) -Iglue tests/glue/json.c glue/json.c $($(1)_JSB) -o $$@

$(2)gparams: tests/glue/params.c glue/params.c glue/params.h glue/json.c glue/json.h \
             third_party/jsb/jsb.h $(TEST_DEPS) $($(1)_JSB) | $(B)
	$($(1)_CC) -Iglue tests/glue/params.c glue/params.c glue/json.c $($(1)_JSB) $(MATH_LIBS) -o $$@

$(2)gstatus: tests/glue/status.c glue/status.h $(TEST_DEPS) | $(B)
	$($(1)_CC) -Iglue tests/glue/status.c -o $$@

$(2)http: tests/server/http.c server/http.c server/http.h server/mono.h \
          core/osal.c $(ZC_SRC) core/zc.h $(TEST_DEPS) | $(B)
	$($(1)_CC) -Iserver $(INC_zc) tests/server/http.c server/http.c core/osal.c $(ZC_SRC) -o $$@

$(2)mergesets: tests/core/merge_old.c  # #included by mergesets.c
endef

# The run targets of lane $(1), named $(2)NAME, running $(3)NAME. Each test is its own target, so
# that make -j overlaps them (all use mkdtemp directories).
define test_runs
.PHONY: $(addprefix $(2),$(RUN_NAMES))

$(addprefix $(2),$(filter-out $(SHARDED),$(UNIT_TESTS))): $(2)%: $(3)%
	$($(1)_RUNNER) $$<

$(addprefix $(2)fault-,$(FAULT_SCN)): $(2)fault-%: $(3)fault
	$($(1)_RUNNER) $$< -s $$* $($(1)_FAULT)
endef

# The shards of test $(3), named $(1)$(3)-K, running $(2)$(3).
define shard_runs
$(addprefix $(1)$(3)-,$(SHARDS)): $(1)$(3)-%: $(2)$(3)
	$(4) $$< -s $$* -n $(words $(SHARDS))
endef

$(foreach l,$(TEST_LANES),$(eval $(call test_binaries,$(l),$(B)/$($(l)_BIN))))
$(foreach l,$(TEST_LANES),$(eval $(call test_runs,$(l),$($(l)_RUN),$(B)/$($(l)_BIN))))
$(foreach l,$(TEST_LANES),$(foreach t,$(SHARDED),$(eval $(call shard_runs,$($(l)_RUN),$(B)/$($(l)_BIN),$(t),$($(l)_RUNNER)))))

# An opt-in maintainer tool. With no DEP it checks upstream pins; a named dependency previews
# one exact version/commit, and APPLY=1 copies its vetted files and updates third_party/README.md.
.PHONY: deps-update
deps-update:
	@python3 tools/deps_update.py $(if $(DEP),$(DEP),check) $(if $(REF),--ref $(REF)) \
	  $(if $(VERSION),--version $(VERSION)) $(if $(filter 1,$(APPLY)),--apply)

# Gather advisory evidence for the pinned vendors; not an exhaustive security audit or a build gate.
.PHONY: deps-audit
deps-audit:
	@python3 tools/deps_audit.py $(if $(DEP),--dep $(DEP))

# ---- Fuzzing ------------------------------------------------------------------------------------
# tests/fuzz/TARGET.c defines LLVMFuzzerTestOneInput for one input-facing part (README.md there).
# check-fuzz, part of sanitize, links each with tests/fuzz/replay.c on the sanitizer lane's compile
# line, any compiler, and replays the target's saved inputs (tests/fuzz/corpus/TARGET). make fuzz
# links them with libFuzzer (FUZZ_CC, clang by default) and fuzzes each for FUZZ_SECONDS (make -j
# fuzz runs them at once; fuzz-TARGET runs one), keeping what it finds in $(B)/fuzz/TARGET/corpus
# and a failing input as $(B)/fuzz/TARGET/crash-*.
# FUZZ_ARGS passes more libFuzzer options (-jobs=4, -max_len=...).

FUZZ_TARGETS  = http json ingest lgql zc restore import
FUZZ_CC      ?= clang
FUZZ_SECONDS ?= 60
FUZZ_FLAGS    = -std=gnu99 -O1 -g -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=undefined \
                -fno-omit-frame-pointer $(WARN) $(INC) -pthread
FUZZ_CONFIG   = $(FUZZ_CC) $(FUZZ_FLAGS)
FUZZ_INC      = -Iserver -Iglue -Itests/core $(INC_zc)
FUZZ_REPLAY   = $(addprefix $(B)/replay_,$(FUZZ_TARGETS))

fuzz_http_SRC  = tests/fuzz/http.c core/osal.c $(ZC_SRC)
fuzz_http_DEPS = server/http.c server/http.h server/mono.h core/osal.h core/zc.h
fuzz_http_LIBS =
fuzz_json_SRC  = tests/fuzz/json.c glue/json.c third_party/jsb/jsb.c
fuzz_json_DEPS = glue/json.h third_party/jsb/jsb.h core/lg_error.h
fuzz_json_LIBS =
fuzz_zc_SRC    = tests/fuzz/zc.c $(ZC_SRC)
fuzz_zc_DEPS   = core/zc.h
fuzz_zc_LIBS   =
# ingest runs on the whole core: the replay links the sanitizer lane's library, and the fuzzer
# compiles the core's sources itself so that libFuzzer sees their coverage (LMDB stays plain)
fuzz_ingest_SRC  = tests/fuzz/ingest.c glue/json.c $(NOSYNC)
fuzz_ingest_DEPS = glue/json.h tests/core/tmphelp.h $(wildcard core/*.h)
fuzz_ingest_LIBS = $(SAN_LMDB)
fuzz_ingest_SAN  = $(B)/liblg-core-san.a
fuzz_ingest_ARGS = -dict=tests/fuzz/ingest.dict
fuzz_ingest_CORE = -DSPLICE_CKPT_N=64 -I$(LMDB) -Ithird_party/xxhash third_party/jsb/jsb.c \
                   $(MINIZ)/miniz.c $(addprefix core/,$(addsuffix .c,$(filter-out jsb miniz,$(san_NAMES))))
# lgql likewise: a query, compiled and matched on a small seeded graph
fuzz_lgql_SRC    = $(fuzz_ingest_SRC:tests/fuzz/ingest.c=tests/fuzz/lgql.c)
fuzz_lgql_DEPS   = $(fuzz_ingest_DEPS)
fuzz_lgql_LIBS   = $(fuzz_ingest_LIBS)
fuzz_lgql_SAN    = $(fuzz_ingest_SAN)
fuzz_lgql_ARGS   = -dict=tests/fuzz/lgql.dict
fuzz_lgql_CORE   = $(fuzz_ingest_CORE)
# interchange documents are parsed through the glue's JSON reader before reaching the core validators
fuzz_restore_SRC  = tests/fuzz/restore.c glue/json.c $(NOSYNC)
fuzz_restore_DEPS = tests/fuzz/interchange.h glue/json.h tests/core/tmphelp.h $(wildcard core/*.h)
fuzz_restore_LIBS = $(SAN_LMDB)
fuzz_restore_SAN  = $(B)/liblg-core-san.a
fuzz_restore_CORE = $(fuzz_ingest_CORE)
fuzz_restore_ARGS = -dict=tests/fuzz/restore.dict
fuzz_import_SRC   = tests/fuzz/import.c glue/json.c $(NOSYNC)
fuzz_import_DEPS  = $(fuzz_restore_DEPS)
fuzz_import_LIBS  = $(SAN_LMDB)
fuzz_import_SAN   = $(B)/liblg-core-san.a
fuzz_import_CORE  = $(fuzz_ingest_CORE)
fuzz_import_ARGS  = -dict=tests/fuzz/import.dict

# $(1) is the target; _SAN is what only the replay links, _CORE what only the fuzzer compiles, _ARGS
# the target's own libFuzzer options
define fuzz_target
$(B)/replay_$(1): $(fuzz_$(1)_SRC) $(fuzz_$(1)_DEPS) $(fuzz_$(1)_SAN) $(fuzz_$(1)_LIBS) tests/fuzz/replay.c \
                  $(FLAGS_STAMP) | $(B)
	$(SAN_CC) $(FUZZ_INC) $(fuzz_$(1)_SRC) tests/fuzz/replay.c $(fuzz_$(1)_SAN) $(fuzz_$(1)_LIBS) $(MATH_LIBS) -o $$@

$(B)/fuzz_$(1): $(fuzz_$(1)_SRC) $(fuzz_$(1)_DEPS) $(filter %.c,$(fuzz_$(1)_CORE)) $(fuzz_$(1)_LIBS) \
                $(B)/FUZZ_CONFIG.stamp | $(B)
	$(FUZZ_CC) $(FUZZ_FLAGS) $(FUZZ_INC) $(fuzz_$(1)_SRC) $(fuzz_$(1)_CORE) $(fuzz_$(1)_LIBS) $(MATH_LIBS) -o $$@
endef
$(foreach t,$(FUZZ_TARGETS),$(eval $(call fuzz_target,$(t))))

.PHONY: check-fuzz fuzz $(addprefix fuzz-,$(FUZZ_TARGETS))
check-fuzz: $(FUZZ_REPLAY)
	@for t in $(FUZZ_TARGETS); do $(SAN_RUN) $(B)/replay_$$t tests/fuzz/corpus/$$t || exit 1; done

# one target per fuzzer, so that make -j runs them side by side
fuzz: $(addprefix fuzz-,$(FUZZ_TARGETS))

$(addprefix fuzz-,$(FUZZ_TARGETS)): fuzz-%: $(B)/fuzz_%
	@mkdir -p $(B)/fuzz/$*/corpus
	$< -max_total_time=$(FUZZ_SECONDS) -artifact_prefix=$(B)/fuzz/$*/ $(fuzz_$*_ARGS) $(FUZZ_ARGS) \
	   $(B)/fuzz/$*/corpus tests/fuzz/corpus/$*

# every binary the gates run, both lanes: make verify builds them all first, so that a warning
# fails it there
.PHONY: binaries
binaries: $(B)/lgd $(B)/mac_pool $(B)/san_mac_pool $(B)/mac_recovery $(B)/san_mac_recovery $(foreach l,$(TEST_LANES),$(addprefix $(B)/$($(l)_BIN),$(TEST_BINS))) $(FUZZ_REPLAY)

# ---- Checks -------------------------------------------------------------------------------------

.PHONY: check check-c fault sanitize check-jsb check-ui check-globals check-errno check-sprintf check-spelling check-layers check-deps-update check-deps-audit

check: docs-check check-c check-layers check-jsb check-ui check-globals check-errno check-sprintf check-spelling check-deps-update check-deps-audit

# make -j starts targets in the order listed, so the long tests come first
check-c: run-mac_pool run-mac_recovery $(addprefix run-,$(RUN_NAMES))

# the full fault run (each fault-* scenario is also part of check); ARGS=-v shows every trial
fault: $(B)/fault
	$(B)/fault $(ARGS)

sanitize: san-run-mac_pool san-run-mac_recovery $(addprefix san-run-,$(RUN_NAMES)) check-fuzz

# macOS: ASan's shadow memory leaves no room for malloc's nano zone, which then says so on every
# run. Without the zone malloc uses its regular one; other systems ignore the variable.
sanitize check-fuzz $(addprefix san-run-,$(RUN_NAMES)) $(addprefix inc-san-run-,$(RUN_NAMES)): export MallocNanoZone = 0

check-deps-audit:
	python3 -m unittest discover -s tests/tools -p 'test_deps_audit.py'

check-deps-update:
	python3 -m unittest discover -s tests/tools -p 'test_deps_update.py'

check-jsb:
	$(MAKE) -C third_party/jsb check release=0 >/dev/null && cd third_party/jsb && ./check
	python3 tests/jsb_cmp_fuzz.py -n 20000 --jsb-src third_party/jsb/jsb.c

# web UI logic (tests/ui/*.test.mjs, node:test, no DOM); skipped with a note without node
# the pinned Node once make browser-deps has fetched it, else node from PATH (tools/node.sh)
NODE ?= $(shell tools/node.sh path)
check-ui:
	@NODE="$(NODE)" tools/check_ui.sh

# No hidden global state (docs/ARCHITECTURE.md): compile every first-party source and look for
# mutable data symbols. LTO objects hold bytecode instead of data symbols, so these are always
# compiled without -flto.
GLOBALS_SRC = $(wildcard core/*.c) $(GLUE_SRC) syncd/syncd.c lgd/main.c lgd/cipher.c
GLOBALS_OBJ = $(addprefix $(B)/globals/,$(notdir $(GLOBALS_SRC:.c=.o)))
GLOBALS_CC  = $(CC) -std=gnu99 $(filter-out -flto%,$(CFLAGS)) $(WARN) $(INC) $(WEB_INC) \
              $(DOCS_DEF) $(UI_DEF) -pthread -Iglue -Ilgd

# $(1) is a source file
define globals_obj
$$(B)/globals/$(notdir $(1:.c=.o)): $(1) $$(FLAGS_STAMP) | $$(B)/globals
	$$(GLOBALS_CC) $$(INC_$(basename $(notdir $(1)))) -MMD -MP -c $$< -o $$@
endef
$(foreach s,$(GLOBALS_SRC),$(eval $(call globals_obj,$(s))))
-include $(wildcard $(B)/globals/*.d)

$(B)/globals:
	mkdir -p $@

check-globals: $(GLOBALS_OBJ)
	@tools/check_globals.sh $(GLOBALS_OBJ) && echo "check-globals: ok"

# nothing above the storage engine speaks errno or engine codes (docs/CONTRIBUTING.md)
check-errno:
	@python3 tools/check_errno.py

# no sprintf or vsprintf: macOS deprecates them, so -Werror fails there (a Linux build never notices)
check-sprintf:
	@python3 tools/check_sprintf.py

# American English, in the sources and the docs alike (AGENTS.md)
check-spelling:
	@python3 tools/check_spelling.py

# the web layer builds against only the WEB_HDRS of core/
check-layers:
	@CC="$(CC)" WARN="$(WARN)" WEB_HDRS="$(WEB_HDRS)" tools/check_layers.sh $(B)

# ---- Checks that run lgd ------------------------------------------------------------------------
# tools/guard_lgd.sh fails each of these if a server process outlives it.

.PHONY: check-http check-netdemo check-fsdemo check-bench check-minimal check-ui-browser browser-deps bench verify

LGD_ABS = $(abspath $(B))/lgd

# check-http runs against the built-in cipher (unless ENCRYPT=none) and every plugin in TEST_PLUGINS
empty  :=
space  := $(empty) $(empty)
CIPHERS = $(if $(filter-out none,$(ENCRYPT)),builtin:)$(subst $(space),:,$(abspath $(TEST_PLUGINS)))

# the black-box suite (tests/http)
HTTP_PY     ?= python3
HTTP_STAMPS ?=
HTTP_SKIP   ?=
check-http: $(B)/lgd $(TEST_PLUGINS)
	@CIPHERS="$(CIPHERS)" BUILTIN="$(ENCRYPT)" HTTP_PY="$(HTTP_PY)" HTTP_ARGS="$(HTTP_ARGS)" \
	  HTTP_STAMPS="$(HTTP_STAMPS)" HTTP_SKIP="$(HTTP_SKIP)" \
	  tools/guard_lgd.sh check-http "$(LGD_ABS)" tools/check_http.sh

# an offline end-to-end run of examples/netdemo/ on the world of seed 1 (about 5 s)
check-netdemo: $(B)/lgd
	@tools/guard_lgd.sh check-netdemo "$(LGD_ABS)" sh -c 'exec python3 examples/netdemo/test_netdemo.py --lgd "$$LGD"'

# an offline end-to-end run of examples/fsdemo/ on the collections of seed 1 (about 10 s); the parts that need 7z, the Sleuth
# Kit, pdftotext, mke2fs or debugfs are skipped where those are missing (test_fsdemo.py --probe names them)
check-fsdemo: $(B)/lgd
	@tools/guard_lgd.sh check-fsdemo "$(LGD_ABS)" sh -c 'exec python3 examples/fsdemo/test_fsdemo.py --lgd "$$LGD"'

# every scenario of examples/bench/ at a small size: checks the answers, claims nothing about speed
check-bench: $(B)/lgd
	@tools/guard_lgd.sh check-bench "$(LGD_ABS)" tools/check_bench.sh $(if $(filter none,$(ENCRYPT)),,cipher)

# the smallest build (DOCS=0 UI=0 ENCRYPT=none) compiles clean and passes check-http, in a scratch
# directory under $(B)
check-minimal:
	@tools/check_minimal.sh "$(MAKE)" $(B)/minimal

# drives the UI in a real browser (needs what make browser-deps installs, see docs/CONTRIBUTING.md);
# BROWSER is chromium, firefox or webkit
BROWSER ?= chromium
check-ui-browser: $(B)/lgd
	@NODE="$(NODE)" BROWSER="$(BROWSER)" tools/guard_lgd.sh check-ui-browser "$(LGD_ABS)" tools/check_ui_browser.sh

# fetches the pinned Node (tools/node.pin) and installs the browser test's pinned packages into tests/ui/browser
# (opt-in, needs the network; never run by the build)
browser-deps:
	@NODE="$(NODE)" BROWSER="$(BROWSER)" tools/browser_deps.sh

# Opt-in measurements, always of an LTO build (numbers from the default build are not worth
# quoting), for example: make bench BENCH_ARGS="--shape random -n 1000000"
bench: release
	python3 examples/bench/bench.py --lgd $(LTO_DIR)/lgd $(BENCH_ARGS)

# every gate, in one make -j; what it runs, and how, is in tools/verify.sh
verify:
	@NODE="$(NODE)" tools/verify.sh "$(MAKE)" $(B)

# ---- quick and changed: run only what an edit can affect ----------------------------------------
# tools/run_stamped.sh keeps a stamp per step under $(B)/stamps: a hash of everything the step
# reads, written when the step passes. The step is skipped until that content changes. A C test is
# keyed on its binary, so an edit to the core reruns exactly the tests whose binary changed. These
# are for iterating: make verify is the gate and never uses stamps. FORCE_RUN=1 ignores the stamps;
# delete $(B)/stamps (or make clean) to start over.
#   make quick    the light tests of the plain lane, the quick HTTP modules, docs and UI logic
#   make changed  also the slow C tests in both lanes, every HTTP module and the static checks
# SLOW_NAMES are the tests that took 2 s or more serially on 2026-12-05 (each light test took well
# under 2 s), HTTP_SLOW the HTTP modules over 3 s. Move a test between the sets when its time changes.

STAMPS      = $(B)/stamps
RUN_STAMP   = tools/run_stamped.sh
SLOW_NAMES  = $(filter fault-% alloc-% http-% lgqlops-%,$(RUN_NAMES)) splice req index
QUICK_NAMES = $(filter-out $(SLOW_NAMES),$(RUN_NAMES))
HTTP_SLOW   = test_wait_claim test_wait_default test_wait test_query_answer test_query_deadline test_sync

# the binary that run target $(1) executes, in the lane whose binaries are named $(2)NAME: fault-*
# run fault, shards their test, and the rest are their own binary
bin_of = $(B)/$(2)$(if $(filter fault-%,$(1)),fault,$(firstword $(subst -, ,$(1))))

# $(1) is a run target prefix, $(2) a binary prefix, $(3) a test
define inc_run
.PHONY: inc-$(1)$(3)
inc-$(1)$(3): $(call bin_of,$(3),$(2))
	@$(RUN_STAMP) $(STAMPS)/$(1)$(3) $$< -- $(MAKE) -s $(1)$(3)
endef
$(foreach l,$(TEST_LANES),$(foreach n,$(RUN_NAMES),$(eval $(call inc_run,$($(l)_RUN),$($(l)_BIN),$(n)))))

.PHONY: quick changed inc-docs inc-ui inc-static inc-spelling inc-http inc-http-quick

quick: $(addprefix inc-run-,$(QUICK_NAMES)) inc-docs inc-ui inc-http-quick

# the slow tests first, as in check-c, so that make -j overlaps them with the rest
changed: $(addprefix inc-run-,$(SLOW_NAMES)) $(addprefix inc-san-run-,$(SLOW_NAMES)) \
         $(addprefix inc-run-,$(QUICK_NAMES)) $(addprefix inc-san-run-,$(QUICK_NAMES)) \
         inc-docs inc-ui inc-static inc-spelling inc-http

# the Markdown, the spec, the generator and the one source file the docs quote; @names because the
# link check looks at which files exist
inc-docs:
	@$(RUN_STAMP) $(STAMPS)/docs docs README.md AGENTS.md NOTICE \
	  tools/gen_docs.py tools/check_links.py @names -- $(MAKE) -s docs-check

inc-ui:
	@$(RUN_STAMP) $(STAMPS)/ui ui tests/ui tools/check_ui.sh -- $(MAKE) -s check-ui

# the checks that read all the sources
inc-static:
	@$(RUN_STAMP) $(STAMPS)/static core glue server syncd lgd crypto tests examples tools Makefile third_party/jsb \
	  @names -- $(MAKE) -s check-globals check-errno check-sprintf check-jsb check-layers check-deps-update check-deps-audit

# the one check that reads the docs and the UI as well as the code
inc-spelling:
	@$(RUN_STAMP) $(STAMPS)/spelling README.md AGENTS.md NOTICE Makefile docs ui core glue server syncd lgd crypto tests \
	  examples tools -- $(MAKE) -s check-spelling

inc-http: $(B)/lgd $(TEST_PLUGINS)
	@$(MAKE) -s check-http HTTP_STAMPS=$(abspath $(STAMPS)) HTTP_SKIP=

inc-http-quick: $(B)/lgd $(TEST_PLUGINS)
	@$(MAKE) -s check-http HTTP_STAMPS=$(abspath $(STAMPS)) HTTP_SKIP="$(HTTP_SLOW)"

# ---- Docs and housekeeping ----------------------------------------------------------------------

.PHONY: docs docs-check clean

docs:
	python3 tools/gen_docs.py

docs-check:
	python3 tools/gen_docs.py --check
	python3 tools/check_links.py

clean:
	rm -rf build $(LTO_DIR)

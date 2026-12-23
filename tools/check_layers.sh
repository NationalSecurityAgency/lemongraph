#!/bin/bash
# usage: check_layers.sh BUILD_DIR   (make check-layers). Environment from the Makefile: CC WARN WEB_HDRS.
# The web layer (glue, lgd, syncd, the HTTP server) may include only the WEB_HDRS headers of core/: it is compiled against a
# directory holding just those.
set -e
b=$1
inc=$b/include-check; rm -rf "$inc"; mkdir -p "$inc"; trap 'rm -rf "$inc"' EXIT
cp $WEB_HDRS "$inc/"
for f in glue/glue.c glue/json.c glue/params.c syncd/syncd.c lgd/main.c lgd/cipher.c server/http.c; do
	$CC -std=gnu99 $WARN -Werror -I"$inc" -Iglue -Isyncd -Iserver -Ilgd -Ithird_party/monocypher -DLG_DOCS -DLG_UI -c "$f" -o "$inc/$(basename "$f").o" || { echo "check-layers: failed to compile $f with restricted core headers" >&2; exit 1; }
done
echo "check-layers: ok"

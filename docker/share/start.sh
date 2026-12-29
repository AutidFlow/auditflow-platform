#!/bin/sh
set -eu
umask 077
# Receive only a SHA-512 crypt verifier. No password in the image, argv or logs.
printf '%s\n' "${GUEST_VERIFIER:?Missing guest verifier}" | grep -Eq '^\$6\$[./0-9A-Za-z]{1,16}\$[./0-9A-Za-z]{86}$'
[ "$(printf '%s' "$GUEST_VERIFIER" | wc -l)" -eq 0 ]
printf 'guest:%s\n' "$GUEST_VERIFIER" > /tmp/guest
unset GUEST_VERIFIER
exec nginx -g 'daemon off;'

# Turns a running platform into a demo: a month of history and a trickle of live
# events. The Postgres image because the stack pulls it anyway, and psql, wget and
# a shell are all this needs.
FROM postgres:16.16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93
WORKDIR /demo
COPY seed.sh seed.sql stream.sh runtime.sql ./
USER 10001:10001
ENTRYPOINT ["sh"]

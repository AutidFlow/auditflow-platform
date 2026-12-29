#!/bin/sh
# One-use certificate. Only the fake endpoints mount /keys. Java clients get
# just the public certificate in /tls, with ordinary hostname checks enabled.
set -eu
umask 077
keytool -genkeypair -alias fixture -keystore /keys/server.p12 -storetype PKCS12 \
  -storepass disposable -keyalg RSA -keysize 2048 -validity 2 -dname CN=receivers \
  -ext SAN=DNS:receivers,DNS:collector-tls -ext EKU=serverAuth
keytool -exportcert -alias fixture -keystore /keys/server.p12 -storepass disposable -file /tmp/fixture.cer
keytool -importcert -alias fixture -keystore /tls/trust.p12 -storetype PKCS12 \
  -storepass disposable -file /tmp/fixture.cer -noprompt
chmod 0444 /keys/server.p12 /tls/trust.p12

#!/usr/bin/env bash
# JDK-only regression test, no Minecraft or external network services.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
keytool -genkeypair -alias fixture -keyalg RSA -keysize 2048 \
    -validity 1 -dname CN=localhost -ext SAN=dns:localhost -storetype PKCS12 \
    -keystore "$work/fixture.p12" -storepass testpassword -keypass testpassword -noprompt
mkdir "$work/classes"
java -m jdk.compiler/com.sun.tools.javac.Main -d "$work/classes" \
    src/main/java/cn/zbx1425/resourcepackupdater/io/network/HttpClientFactory.java tests/HttpClientTlsTest.java
java -cp "$work/classes" HttpClientTlsTest "$work/fixture.p12" untrusted
java -Djavax.net.ssl.trustStore="$work/fixture.p12" -Djavax.net.ssl.trustStorePassword=testpassword \
    -cp "$work/classes" HttpClientTlsTest "$work/fixture.p12" trusted

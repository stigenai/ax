#!/usr/bin/env bash
# Runs the proxy config in Docker against a fake atenet-router that needs a
# client certificate. Checks each access rule.
set -euo pipefail
cd "$(dirname "$0")"
image=$(sed -n 's/^ *image: *//p' deployment.yaml)
t=$(mktemp -d) net=ax-router-proxy-test-$$
trap 'docker rm -f "$net-router" "$net-proxy" >/dev/null 2>&1; docker network rm "$net" >/dev/null 2>&1; rm -rf "$t"' EXIT

cert() { # <dir> <name> <san>
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj "/CN=$2" \
    -addext "subjectAltName=$3" -keyout "$t/$1/$2.key" -out "$t/$1/$2.crt" 2>/dev/null
}
mkdir -p "$t"/{serving,client,users,router}
cert serving tls DNS:proxy.test
cert router router DNS:atenet-router.ate-system.svc
cert client c URI:spiffe://cluster.local/ns/ax-system/sa/ax-router-proxy
cat "$t/client/c.key" "$t/client/c.crt" >"$t/client/client.pem"
cp "$t/router/router.crt" "$t/client/router-ca.pem"
cp "$t/client/c.crt" "$t/router/client-ca.crt"
echo "manager:{SHA}$(printf secret | openssl dgst -sha1 -binary | base64)" >"$t/users/htpasswd"
cat >"$t/router/envoy.yaml" <<'EOF'
static_resources:
  listeners:
  - address: { socket_address: { address: 0.0.0.0, port_value: 443 } }
    filter_chains:
    - transport_socket:
        name: tls
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext
          require_client_certificate: true
          common_tls_context:
            alpn_protocols: [h2]
            tls_certificates: [{ certificate_chain: { filename: /r/router.crt }, private_key: { filename: /r/router.key } }]
            validation_context: { trusted_ca: { filename: /r/client-ca.crt } }
      filters:
      - name: hcm
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
          stat_prefix: r
          http_filters:
          - name: router
            typed_config: { "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router }
          route_config:
            response_headers_to_add:
            - header: { key: x-saw, value: "%REQ(:AUTHORITY)% %REQ(ATE-TARGET-ACTOR)% auth=%REQ(AUTHORIZATION)% %DOWNSTREAM_PEER_URI_SAN%" }
            virtual_hosts: [{ name: r, domains: ["*"], routes: [{ match: { prefix: / }, direct_response: { status: 200 } }] }]
EOF
chmod -R a+rX "$t"
docker network create "$net" >/dev/null
docker run -d --name "$net-router" --network "$net" --network-alias atenet-router.ate-system.svc.cluster.local \
  --user 0 -v "$t/router:/r:ro" --entrypoint envoy "$image" -c /r/envoy.yaml >/dev/null
docker run -d --name "$net-proxy" --network "$net" -p 127.0.0.1::8443 --user 65532 --read-only \
  -v "$PWD:/etc/envoy:ro" -v "$t/users:/run/users:ro" -v "$t/serving:/run/serving:ro" \
  -v "$t/client:/run/router-client:ro" --entrypoint envoy "$image" \
  -c /etc/envoy/envoy.yaml --use-dynamic-base-id >/dev/null
port=$(docker port "$net-proxy" 8443/tcp | cut -d: -f2)

get() { # <curl args>: prints "<code> <x-saw>"
  curl -s --http2 --cacert "$t/serving/tls.crt" --connect-to "proxy.test:443:127.0.0.1:$port" \
    -o /dev/null -w '%{http_code} %header{x-saw}' "$@" https://proxy.test/ || true
}
for _ in $(seq 50); do [ "$(get)" = "401 " ] && break; sleep 0.2; done
want() { # <name> <expected> <curl args>
  local name=$1 exp=$2 out; shift 2; out=$(get "$@")
  if [ "$out" = "$exp" ]; then echo "ok   $name"; else
    echo "FAIL $name: got '$out', want '$exp'"; docker logs "$net-proxy" 2>&1 | tail -5; exit 1; fi
}
actor=ate-target-actor:
want "no credential" "401 " -H "$actor factory/w1"
want "wrong password" "401 " -u manager:wrong -H "$actor factory/w1"
want "unknown user" "401 " -u other:secret -H "$actor factory/w1"
want "other atespace" "403 " -u manager:secret -H "$actor prod/w1"
want "atespace with the same prefix" "403 " -u manager:secret -H "$actor factory2/w1"
want "no actor" "403 " -u manager:secret
want "two actor headers" "403 " -u manager:secret -H "$actor prod/w1" -H "$actor factory/w1"
want "two actor headers, other order" "403 " -u manager:secret -H "$actor factory/w1" -H "$actor prod/w1"
want "two actors in one header" "403 " -u manager:secret -H "$actor factory/w1,prod/w1"
want "path in the actor" "403 " -u manager:secret -H "$actor factory/../prod/w1"
want "manager" "200 atenet-router.ate-system.svc factory/w1 auth= spiffe://cluster.local/ns/ax-system/sa/ax-router-proxy" \
  -u manager:secret -H "$actor factory/w1"

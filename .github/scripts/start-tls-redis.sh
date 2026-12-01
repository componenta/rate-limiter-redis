#!/usr/bin/env bash
set -euo pipefail
export REDIS_TLS_FIXTURES="$RUNNER_TEMP/redis-tls"
echo "REDIS_TLS_FIXTURES=$REDIS_TLS_FIXTURES" >> "$GITHUB_ENV"
mkdir -p "$REDIS_TLS_FIXTURES"
cd "$REDIS_TLS_FIXTURES"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=Redis test CA' -keyout ca.key -out ca.crt
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=Untrusted test CA' -keyout other-ca.key -out other-ca.crt
openssl req -new -newkey rsa:2048 -nodes -subj '/CN=localhost' -keyout server.key -out server.csr
printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile server.ext -out server.crt
openssl req -new -newkey rsa:2048 -nodes -subj '/CN=Redis IPv6 test' -keyout ipv6.key -out ipv6.csr
printf 'subjectAltName=IP:::1\nextendedKeyUsage=serverAuth\n' > ipv6.ext
openssl x509 -req -in ipv6.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile ipv6.ext -out ipv6.crt
# Trusted certificates that distinguish typed SAN from a CN fallback.
issue() {
  local name="$1" cn="$2" san="$3"
  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$cn" -keyout "$name.key" -out "$name.csr"
  printf 'extendedKeyUsage=serverAuth\n' > "$name.ext"
  if [ -n "$san" ]; then printf 'subjectAltName=%s\n' "$san" >> "$name.ext"; fi
  openssl x509 -req -in "$name.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile "$name.ext" -out "$name.crt"
}
issue cn-ipv6 ::1 ''
issue wrong-ipv6-san ::1 'DNS:localhost'
issue cn-ipv4 127.0.0.1 ''
issue wrong-ipv4-san 127.0.0.1 'IP:127.0.0.2'
issue cn-dns localhost ''
issue wrong-dns-san localhost 'DNS:wrong.invalid'
issue ipv4 different.invalid 'IP:127.0.0.1'
issue wildcard different.invalid 'DNS:*.cache.example'
issue absolute-dns different.invalid 'DNS:rl-absolute.test'
issue absolute-dns-wrong rl-absolute.test 'DNS:wrong.invalid'
# Resolve the test-only absolute name locally, not through external DNS.
printf '%s\n' '127.0.0.1 rl-absolute.test rl-absolute.test.' | sudo tee -a /etc/hosts >/dev/null
getent ahostsv4 rl-absolute.test. | grep '127.0.0.1' >/dev/null

issue mixed different.invalid 'DNS:redis.example,IP:127.0.0.1,IP:::1'
openssl req -new -newkey rsa:2048 -nodes -subj '/CN=Rate limiter test' -keyout client.key -out client.csr
printf 'extendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile client.ext -out client.crt
# Disposable fixture keys, not production credentials. Redis runs
# as an unprivileged user in the container.
chmod a+r server.key
docker run -d --network host --name rl-tls -v "$REDIS_TLS_FIXTURES:/certs:ro" redis:8.4 redis-server \
  --port 0 --tls-port 7200 --tls-cert-file /certs/server.crt --tls-key-file /certs/server.key \
  --tls-ca-cert-file /certs/ca.crt --tls-auth-clients yes --tls-protocols 'TLSv1.2 TLSv1.3' \
  --appendonly no --save ""
for attempt in $(seq 1 30); do
  if docker exec rl-tls redis-cli --tls --cacert /certs/ca.crt --cert /certs/client.crt --key /certs/client.key -h localhost -p 7200 ping | grep -q PONG; then break; fi
  sleep 1
done
docker exec rl-tls redis-cli --tls --cacert /certs/ca.crt --cert /certs/client.crt --key /certs/client.key -h localhost -p 7200 ping | grep -q PONG

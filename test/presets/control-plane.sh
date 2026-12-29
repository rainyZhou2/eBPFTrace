#!/bin/sh
set -eu
umask 077
cd /tmp
for blob in /var/lib/containerd/*content*/blobs/sha256/*; do
  [ "$(stat -c %s "$blob")" -gt 9000000 ] || continue
  for name in etcd kube-apiserver; do
    [ ! -e "$name" ] || continue
    if tar tf "$blob" 2>/dev/null | grep -qx "usr/local/bin/$name"; then
      printf '%s  %s\n' "${blob##*/}" "$blob" | sha256sum -c -
      tar xOf "$blob" "usr/local/bin/$name" > "$name"
      chmod 700 "$name"
    fi
  done
done
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=presets -addext keyUsage=critical,keyCertSign,cRLSign -keyout ca.key -out ca.crt
for name in api bootstrap; do
  subject=/CN=localhost
  if [ "$name" = bootstrap ]; then subject=/CN=preset-setup/O=system:masters; fi
  openssl req -newkey rsa:2048 -nodes -subj "$subject" -keyout "$name.key" -out "$name.csr"
  echo 'subjectAltName=DNS:localhost,IP:127.0.0.1' > ext
  openssl x509 -req -in "$name.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile ext -out "$name.crt"
done
openssl verify -x509_strict -verify_ip 127.0.0.1 -CAfile ca.crt api.crt
openssl genrsa -out signing.key 2048
./etcd --data-dir=/tmp/etcd-data --listen-client-urls=https://127.0.0.1:2379 \
  --advertise-client-urls=https://127.0.0.1:2379 --trusted-ca-file=ca.crt --client-cert-auth \
  --cert-file=api.crt --key-file=api.key --log-level=warn &
etcd=$!
for n in $(seq 1 15); do
  kill -0 "$etcd"
  if timeout 3 openssl s_client -connect 127.0.0.1:2379 -CAfile ca.crt -cert api.crt -key api.key \
      -verify_return_error -verify_ip 127.0.0.1 </dev/null >/dev/null 2>&1; then break; fi
  if [ "$n" = 15 ]; then echo 'Timed out waiting for etcd TLS' >&2; exit 1; fi
  sleep 1
done
./kube-apiserver --bind-address=127.0.0.1 --advertise-address=127.0.0.1 --secure-port=6443 \
  --etcd-servers=https://127.0.0.1:2379 --etcd-cafile=ca.crt --etcd-certfile=api.crt --etcd-keyfile=api.key \
  --service-cluster-ip-range=10.96.0.0/24 --service-account-issuer=https://kubernetes.default.svc \
  --service-account-signing-key-file=signing.key --service-account-key-file=signing.key \
  --tls-cert-file=api.crt --tls-private-key-file=api.key --client-ca-file=ca.crt \
  --authorization-mode=RBAC --anonymous-auth=false --endpoint-reconciler-type=none &
api=$!
trap 'kill "$api" 2>/dev/null || true; exit' TERM INT
cluster() {
  kubectl --request-timeout=4s --server=https://127.0.0.1:6443 --certificate-authority=ca.crt \
    --client-certificate=bootstrap.crt --client-key=bootstrap.key "$@"
}
for n in $(seq 1 40); do
  kill -0 "$api"
  if cluster get --raw=/readyz >/dev/null 2>&1; then break; fi
  sleep 1
done
cluster create serviceaccount etrace
cluster create role etrace --verb=get,create,update --resource=leases.coordination.k8s.io
cluster create rolebinding etrace --role=etrace --serviceaccount=default:etrace
dest=/var/run/secrets/kubernetes.io/serviceaccount
echo default > "$dest/namespace"
cp ca.crt "$dest/ca.crt"
cluster create token etrace --duration=10m > "$dest/token"
wait "$api"

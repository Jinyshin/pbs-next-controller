#!/bin/bash
set -euo pipefail
umask 077

target=/root/pbs-next-controller.token

actual=$(/usr/local/bin/kubectl \
    --kubeconfig=/root/pbs-next-controller.kubeconfig \
    config view --minify \
    -o jsonpath='{.users[0].user.tokenFile}')

[ "$actual" = "$target" ] || {
    echo "Unexpected kubeconfig tokenFile path"
    exit 1
}

tmp=$(mktemp /root/pbs-next-token.XXXXXX)
trap 'rm -f "$tmp"' EXIT

/usr/local/bin/kubectl \
    --kubeconfig=/etc/rancher/k3s/k3s.yaml \
    --request-timeout=30s \
    create token pbs-next-controller \
    -n pbs-next \
    --duration=24h > "$tmp"

test -s "$tmp"
mv "$tmp" "$target"

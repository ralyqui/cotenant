#!/bin/sh
# Needs Docker.
set -e
cd "$(dirname "$0")/.."

docker build -q -t cotenant-bench -f benches/Dockerfile . >/dev/null

client() {
    docker run --rm --network container:cotenant-server cotenant-bench "$@"
}

quiet() {
    client oha --no-tui -z 10s "$@" -m POST -T application/json -D order.json \
        http://localhost:3000/quiet/order |
        grep -E 'Requests/sec|50.00%|99.00%|responses|error'
}

noisy() {
    client curl -s -o /dev/null -w "Noisy tenant's export: status %{http_code}\n" \
        http://localhost:3000/noisy/export || true
}

for server in without with; do
    echo "== Server $server Cotenant =="
    docker run -d --name cotenant-server --memory 512m --memory-swap 512m \
        cotenant-bench "/$server/release/server" >/dev/null
    trap 'docker rm -f cotenant-server >/dev/null' EXIT
    sleep 1

    echo "Quiet tenant's orders:"
    quiet -c 64

    echo "Quiet tenant's orders, with the noisy one's export starting after 2 seconds:"
    (sleep 2 && noisy) &
    quiet -c 16 -q 5000
    wait

    docker inspect -f 'Killed, out of memory: {{.State.OOMKilled}}' cotenant-server
    docker rm -f cotenant-server >/dev/null
    trap - EXIT
done

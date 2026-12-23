#!/usr/bin/env bash
# Tests compose.yaml: writes data, kills the leader, reads everything, restarts the old node. Runs in GitHub Actions.
# Deletes the volumes of this project at the start and at the end.
set -euo pipefail
cd "$(dirname "$0")/.."

KEYS=500
INSIDE=1=node1:7000,2=node2:7000,3=node3:7000

# Sends every line of the input as one command. $1 is the node in whose container the client runs.
cli() { docker compose exec -T "$1" /jre/bin/java -jar /raftkv.jar cli "$INSIDE"; }
status() { docker compose exec -T "node$1" /jre/bin/java -jar /raftkv.jar cli localhost:7000 STATUS 2>/dev/null || true; }
field() { sed -n "s/.* $1=\([^ ]*\).*/\1/p"; }

await() { # what, command
    for _ in $(seq 60); do
        if "$2"; then return; fi
        sleep 1
    done
    echo "not reached: $1" >&2
    return 1
}
fail() { echo "$1" >&2; exit 1; }

find_leader() {
    leader=
    for id in $running; do
        if [ "$(status "$id" | field role)" = LEADER ]; then leader=$id; fi
    done
    [ -n "$leader" ]
}
all_equal() { # the same term, leader, number of keys and applied index on all three nodes
    local views
    views=$(for id in 1 2 3; do
        status "$id" | sed -n 's/.* \(term=[^ ]* leader=[^ ]* keys=[^ ]*\) .* \(applied_index=[^ ]*\).*/\1 \2/p'
    done)
    [ "$(wc -l <<<"$views")" = 3 ] && [ "$(sort -u <<<"$views" | wc -l)" = 1 ]
}
write() { seq "$1" "$2" | sed 's/.*/PUT key& value&/' | cli "$3" | grep -cx OK || true; }
check_all() { # the last key that must be there, node of the client
    diff <(seq 1 "$1" | sed 's/.*/VALUE "value&"/') <(seq 1 "$1" | sed 's/^/GET key/' | cli "$2") \
        || fail "a value is missing or wrong"
    echo "all $1 values are correct"
}

trap 'code=$?; [ $code = 0 ] || docker compose logs; docker compose down --volumes; exit $code' EXIT
docker compose down --volumes
docker compose up --build --detach
docker image ls raftkv

for id in 1 2 3; do
    [ "$(docker compose exec -T "node$id" id -u)" != 0 ] || fail "node $id runs as root"
done
[ "$(docker compose ps --quiet | xargs docker inspect --format '{{range .Mounts}}{{.Name}}{{end}}' | sort -u | wc -l)" = 3 ] \
    || fail "every node must have its own volume"

running="1 2 3"
await "a leader" find_leader
old=$leader
echo "--- node $old leads, writing $KEYS keys"
[ "$(write 1 $KEYS "node$old")" = $KEYS ] || fail "not every write was acknowledged"

echo "--- killing the leader, node $old"
docker compose kill --signal KILL "node$old"
running=$(tr -d "$old" <<<"$running")
await "a new leader" find_leader
echo "--- node $leader leads now"
check_all $KEYS "node$leader"
[ "$(write $((KEYS + 1)) $((2 * KEYS)) "node$leader")" = $KEYS ] || fail "not every write was acknowledged"

echo "--- restarting node $old, it has to catch up"
docker compose start "node$old"
running="1 2 3"
await "all nodes are equal" all_equal
for id in 1 2 3; do status "$id"; done
check_all $((2 * KEYS)) "node$old"

echo "--- removing all containers, only the volumes stay"
docker compose down
docker compose up --detach
await "a leader" find_leader
check_all $((2 * KEYS)) "node$leader"
echo "compose test passed"

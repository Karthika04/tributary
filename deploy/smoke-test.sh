#!/usr/bin/env bash
# End-to-end check of the docker compose stack, run by CI after `docker compose up`.
# It can also be run by hand from the repository root:
#
#   docker compose up -d --build --wait
#   ./gradlew :cli:installDist
#   deploy/smoke-test.sh
#
# Steps: write through the cluster, kill the Raft leader's container, write again,
# read everything back from the survivors, bring the old leader back and wait for it
# to catch up on all 200, then check that Prometheus scrapes all three brokers and that Grafana
# has the dashboard. Needs curl and jq.
set -euo pipefail

cli=cli/build/install/tributary/bin/tributary
bootstrap=localhost:9292,localhost:9293,localhost:9294
prometheus=http://localhost:9090
grafana=http://localhost:3000
grafana_auth=admin:admin  # Grafana's default login; fine for a local or CI stack
topic=smoke

step() { echo; echo "== $*"; }
fail() { echo "FAILED: $*" >&2; exit 1; }

# retry SECONDS COMMAND...: run COMMAND every 2 s until it succeeds or time runs out.
retry() {
    local deadline=$((SECONDS + $1)); shift
    until "$@"; do
        ((SECONDS < deadline)) || return 1
        sleep 2
    done
}

# promql QUERY: the first value of an instant query, or nothing.
promql() {
    curl -fsS --get "$prometheus/api/v1/query" --data-urlencode "query=$1" \
        | jq -r '.data.result[0].value[1] // empty'
}

expect() { # expect QUERY VALUE: true once the query returns VALUE
    [[ "$(promql "$1")" == "$2" ]]
}

leader_name() { # the compose service name of the current Raft leader, e.g. broker-2
    curl -fsS --get "$prometheus/api/v1/query" --data-urlencode 'query=tributary_raft_leader == 1' \
        | jq -r '.data.result[0].metric.instance // empty' | cut -d: -f1
}

new_leader_besides() { # true once a broker other than $1 reports being the leader
    local now; now=$(leader_name)
    [[ -n "$now" && "$now" != "$1" ]]
}

create_topic() { # creates the topic; true if it exists already (an earlier attempt worked)
    "$cli" create-topic "$topic" --partitions 3 --bootstrap "$bootstrap" \
        || "$cli" topics --bootstrap "$bootstrap" | grep -qw "$topic"
}

produce() { # produce FROM TO: send messages "message-FROM" .. "message-TO"
    seq "$1" "$2" | sed 's/^/message-/' | "$cli" produce "$topic" --bootstrap "$bootstrap" > /dev/null
}

consumed() { # how many messages a fresh read of the whole topic returns
    "$cli" consume "$topic" --bootstrap "$1" --from-beginning \
        --max-messages 1000 --timeout-ms 5000 | wc -l | tr -d ' '
}

step "Waiting for the cluster to elect a leader and create the topic"
retry 60 create_topic || fail "could not create topic $topic"

step "Producing 100 messages"
produce 1 100
[[ "$(consumed "$bootstrap")" == 100 ]] || fail "expected 100 messages"

step "Waiting for Prometheus to scrape all three brokers"
retry 60 expect 'count(up{job="tributary"} == 1)' 3 \
    || fail "Prometheus does not see 3 healthy brokers"
retry 30 expect 'count(tributary_raft_leader == 1)' 1 \
    || fail "expected exactly one Raft leader"

leader=$(leader_name)
[[ -n "$leader" ]] || fail "could not find the leader"
step "Killing the leader ($leader) with SIGKILL"
docker compose kill "$leader"
# The two brokers still running, as client addresses (broker-N listens on 9291+N).
survivors=$(for n in 1 2 3; do [[ "broker-$n" == "$leader" ]] || echo "localhost:$((9291 + n))"; done | paste -sd, -)

step "Waiting for a new leader"
retry 60 new_leader_besides "$leader" || fail "no new leader after stopping $leader"
echo "new leader: $(leader_name)"

step "Producing 100 more messages through the survivors ($survivors)"
bootstrap=$survivors produce 101 200
count=$(consumed "$survivors")
[[ "$count" == 200 ]] || fail "expected 200 messages from the survivors, got $count"

step "Restarting $leader and waiting for it to catch up"
docker compose start "$leader"
retry 60 expect 'count(up{job="tributary"} == 1)' 3 \
    || fail "Prometheus does not see 3 healthy brokers after the restart"
# Every broker applies the Raft log to its own copy of the topic, so each one should
# report 200 records in total once it has caught up.
retry 90 expect 'count(sum by (instance) (tributary_partition_end_offset{topic="smoke"}) == 200)' 3 \
    || fail "not every broker has all 200 records"

step "Checking Grafana"
retry 60 curl -fsS "$grafana/api/health" > /dev/null || fail "Grafana is not healthy"
# Ask for the dashboard by its uid: a search for "Tributary" also finds the folder.
uid=$(curl -fsS -u "$grafana_auth" "$grafana/api/dashboards/uid/tributary-overview" | jq -r '.dashboard.uid // empty')
[[ "$uid" == tributary-overview ]] || fail "dashboard not provisioned (got '$uid')"
datasource=$(curl -fsS -u "$grafana_auth" "$grafana/api/datasources/uid/prometheus/health" | jq -r '.status // empty')
[[ "$datasource" == OK ]] || fail "Grafana cannot reach Prometheus (got '$datasource')"

echo
echo "Smoke test passed: 200 messages, leader $leader killed and restarted, metrics and dashboard up."

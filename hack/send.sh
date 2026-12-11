#!/usr/bin/env bash
# Sends one input to an existing session with grpcurl, then prints the events
# from since_seq on. Usage: hack/send.sh <session-id> <text> [since_seq]
set -euo pipefail
cd "$(dirname "$0")/.."
G=(grpcurl -plaintext -import-path api/v1alpha1 -proto agent_service.proto)
S=$1 TEXT=$2 SINCE=${3:-0}

time "${G[@]}" -d "{\"sessionId\":\"$S\",\"input\":{\"text\":\"$TEXT\"}}" localhost:8080 ax.v1alpha1.AgentService/Send
kubectl ate get actors -a agy 2>/dev/null | awk '{print $2, $4}'
sleep 30
"${G[@]}" -max-time 10 -d "{\"sessionId\":\"$S\",\"sinceSeq\":$SINCE}" localhost:8080 ax.v1alpha1.AgentService/StreamEvents 2>/dev/null |
  python3 -c '
import sys, json, re
for m in re.finditer(r"\{.*?\n\}", sys.stdin.read(), re.S):
    e = json.loads(m.group(0)); k = [x for x in e if x not in ("seq", "time")][0]
    print(e["seq"], k, json.dumps(e[k])[:120])
'

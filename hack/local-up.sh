#!/usr/bin/env bash
# Builds and deploys agy-substrate onto an `ax local` (kind) cluster.
# Needs GEMINI_API_KEY in the environment.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${GEMINI_API_KEY:?set GEMINI_API_KEY}"
CLUSTER=${CLUSTER:-ax-local}
REG=localhost:5001 # kind-registry; atelet maps it to kind-registry:5000 for actor images
TAG=$(date +%s)
AGENT_IMAGE=$REG/agy-agent:$TAG
SERVICE_IMAGE=$REG/agentservice:$TAG

docker build -q -f Dockerfile.agent -t "$AGENT_IMAGE" .
docker build -q -f Dockerfile.service -t "$SERVICE_IMAGE" .
docker push -q "$AGENT_IMAGE"
AGENT_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$AGENT_IMAGE") # actor images must be pinned by digest
echo "agent image: $AGENT_IMAGE"
kind load docker-image --name "$CLUSTER" "$SERVICE_IMAGE"

kubectl ate get atespace agy >/dev/null 2>&1 || kubectl ate create atespace agy
kubectl ate get access-policy -a agy 2>&1 | grep -q "no access policy" &&
  kubectl ate create access-policy -a agy -f hack/access-policy.yaml

sed -e "s#AGENTSERVICE_IMAGE#$SERVICE_IMAGE#" -e "s#AGENT_IMAGE#$AGENT_IMAGE#" deploy.yaml |
  sed -e 's#- --default-atespace=agy#- --default-atespace=agy\n            - --actor-memory-mib=2048#' |
  kubectl apply -f -
kubectl -n agentservice create secret generic gemini --from-literal=api-key="$GEMINI_API_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -
# The template is created once per atespace; drop it so the new image is used.
kubectl ate delete actor-template -a agy agy >/dev/null 2>&1 || true
kubectl -n agentservice rollout restart deploy/agentservice
kubectl -n agentservice rollout status deploy/agentservice --timeout=120s

echo
echo "Ready. In another terminal:"
echo "  kubectl -n agentservice port-forward svc/agentservice 8080:80"
echo "  go run ./cmd/agy-chat"

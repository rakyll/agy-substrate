# agy-substrate

A deliberately tiny take on [AX](https://github.com/google/ax): a stateless
gRPC server that implements AX's **`ax.v1alpha1.AgentService`** and runs every
session as an [Agent Substrate](https://github.com/agent-substrate/substrate)
actor running the `agy` CLI. No manifests, no reconcilers, no database, no
Tasks. Actors are created directly with `ateapi`.

```
client ──gRPC AgentService──▶ agentservice ──ateapi──▶ CreateActor / SuspendActor / DeleteActor
                                   │
                                   └──HTTP──▶ atenet-router ──▶ actor "s-<session>": agentd ──▶ agy --print … --output-format stream-json
                                              (wakes suspended actors)
```

| Piece | What it does |
|---|---|
| [api/v1alpha1](api/v1alpha1/agent_service.proto) | AX's `agent_service.proto`, unchanged except `go_package`, so AX clients (e.g. `ax/examples/agent`) work as-is. |
| [cmd/agentservice](cmd/agentservice/main.go) | Implements AgentService. Maps sessions to actors, proxies to agentd. |
| [cmd/agentd](cmd/agentd/main.go) | Runs in the actor; hosts one session. Runs agy per input, translates stream-json to `Event`s, persists to `/workspace/.session`. |
| [cmd/agy-chat](cmd/agy-chat/main.go) | Minimal REPL client. |
| [Dockerfile.agent](Dockerfile.agent) / [Dockerfile.service](Dockerfile.service) / [deploy.yaml](deploy.yaml) | Images and in-cluster deployment. |

## RPC → Substrate

| RPC | What happens |
|---|---|
| `Send` | First input: `CreateActor` `s-<session_id>` from the shared `agy` ActorTemplate. Then the input goes to agentd through the router (which resumes the actor). Once the session has been idle for `--idle-grace` (10 s), the actor is suspended (`--suspend-idle`). |
| `GetSession` | Read from agentd. |
| `StreamEvents` | Replays + follows agentd's events. Waits, without waking the actor, while it is suspended. Ends with `STATUS_CLOSED` when the actor is deleted. |
| `Cancel` | Kills the running `agy` → `STATUS_CANCELED`. |
| `DeleteSession` | `DeleteActor`. |
| `AnswerPermission`, `CompactSession` | `Unimplemented`. |

agy events map to `Event`s: `text_delta` → `output`, tool steps → `tool_use` / `tool_result`, the final `result` → `STATUS_COMPLETED`/`STATUS_FAILED` with `usage`. Follow-up inputs reuse agy's conversation (`--conversation <id>`).

## Run it locally (on `ax local`)

```bash
export GEMINI_API_KEY=...
./hack/local-up.sh                       # build, push, deploy, set up the agy atespace
kubectl -n agentservice port-forward svc/agentservice 8080:80
go run ./cmd/agy-chat
> write hello.py that prints hi and run it
```

`hack/send.sh <session> <text>` sends to an existing session with grpcurl and replays its events.

## Cluster prerequisites

agentservice needs three permissions an admin grants once:

1. **An atespace it owns.** `kubectl ate create atespace agy` plus [hack/access-policy.yaml](hack/access-policy.yaml); `local-up.sh` does both.
2. **Router ingress.** atenet-router only accepts the SPIFFE IDs in `--ingress-allowed-spiffe-ids`. Add
   `spiffe://cluster.local/ns/agentservice/sa/agentservice` to it (comma-separated) and restart the router.
3. **API access.** The `ate.dev/api-access: "true"` namespace label, already in [deploy.yaml](deploy.yaml).

Each session actor also gets an egress policy that allows TLS to `--egress-hosts` (default
`generativelanguage.googleapis.com`), because Substrate denies egress by default.

## Deploy elsewhere

```bash
docker build -f Dockerfile.agent   -t $REG/agy-agent .   && docker push $REG/agy-agent
docker build -f Dockerfile.service -t $REG/agentservice . && docker push $REG/agentservice
# fill in the image placeholders in deploy.yaml; the agent image must be pinned by @sha256 digest
kubectl apply -f deploy.yaml   # plus workerpool.yaml if the cluster has no WorkerPool
kubectl -n agentservice create secret generic gemini --from-literal=api-key=$GEMINI_API_KEY
```

Or with grpcurl (from the repo root):

```bash
grpcurl -plaintext -import-path api/v1alpha1 -proto agent_service.proto \
  -d '{"input":{"text":"hi"}}' localhost:8080 ax.v1alpha1.AgentService/Send
```

On a local kind cluster, a `Send` to a suspended session resumes its actor and returns in about 0.3 s.

## Limitations (on purpose)

- `PERMISSION_MODE_ASK` is rejected, because agy's print mode can't ask. Unspecified is treated as `BYPASS`.
- The API key is plain env on the ActorTemplate (`--pass-env`), not injected at the egress gateway the way AX does it.
- Snapshots are volume-only: an input that is running when the actor suspends is reported as failed.
- The ActorTemplate is created once per atespace. Changing `--image` needs `kubectl ate delete actor-template agy`.
- There is no auth on agentservice.

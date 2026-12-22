# kubbot

Matrix bot for the homelab, built on [matrix-rust-sdk](https://github.com/matrix-org/matrix-rust-sdk) (E2EE capable).
It joins rooms it's invited to and answers `!commands` (`!help` lists them) as replies.

## Configuration

| Env | Required | Meaning |
|-----|----------|---------|
| `MATRIX_HOMESERVER` | yes | e.g. `http://tuwunel.matrix.svc.cluster.local:8008` |
| `STORE_PASSPHRASE` | yes | encrypts the SQLite store, including the saved session |
| `MATRIX_USER`, `MATRIX_PASSWORD` | first start only | used to log in when there's no saved session |
| `RECOVERY_PASSPHRASE` | no | keeps the cross-signing keys on the server, encrypted under it, so a new device can sign itself |
| `DATA_DIR` | no (`/data`) | holds `store/` |
| `HEALTH_ADDR` | no (`0.0.0.0:8080`) | where the health probes are served |
| `DISABLED_FEATURES` | no | comma-separated features to switch off, from `tekton`, `tofu`, `kyverno`, `cilium` (see [Cluster access](#cluster-access)) |
| `TEKTON_DASHBOARD_URL` | unless `tekton` is disabled | e.g. `https://tekton.local.casasulgorgo.net`, for links to CI runs |
| `OPS_ROOM` | yes | room ID, the only room where `!ci`, `!tofu`, `!kyverno`, `!cilium`, `!problems`, `!ask` and `!debug` answer and where CI runs and tofu plans are posted; use an encrypted, invite-only room |
| `TEKTON_NAMESPACE` | no (`tekton-ci`) | where the PipelineRuns and their pods are |
| `CI_LOG_LINES` | no (`30`) | how many log lines of a failed CI step are posted |
| `TOFU_NAMESPACE` | no (`flux-system`) | where the tofu-controller `Terraform` object is |
| `TOFU_TERRAFORM` | no (`production`) | the `Terraform` object whose plans `!tofu` shows and drift alerts post |
| `KUBECTL_CONTEXT` | no (`homelab`) | kubeconfig context in the `kubectl` command shown to apply a plan |
| `TOFU_POLL_MINUTES` | no (`30`) | how often the pending tofu plan is checked |
| `TEKTON_GC_HOURS` | no (`24`) | a CI run still running after this long is forgotten, in case its end was missed |
| `KUBSAGE_URL` | no | [kubsage](https://github.com/dnnnvx/kubsage)'s base URL, e.g. `http://kubsage.kubsage.svc.cluster.local:8080`, for `!ask` and `!debug`; unset, they say kubsage isn't set up |
| `ALERTS_TOKEN` | no | bearer token Alertmanager's webhook sends (`http_config.authorization`), at least 32 characters; unset, there's no alerts receiver |
| `ALERTS_ADDR` | no (`0.0.0.0:9093`) | where the alerts receiver listens |
| `ALERTMANAGER_URL` | no | Alertmanager's base URL, e.g. `http://alertmanager.observability.svc.cluster.local:9093`: the bot's own checks send their alerts there, and `!problems` lists its alerts; unset, the checks are off and `!problems` says so |
| `ALERT_WATCHDOG_MINUTES` | no (`5`) | how long without vmalert's `Watchdog` before the bot posts that the alerting pipeline is silent |
| `RUST_LOG` | no | tracing filter, default `info,matrix_sdk=warn` |

Any variable can instead be given as `<NAME>_FILE`, pointing at a file holding the value (for mounted secrets).

Everything lives in `store/`: the crypto state and the session (access token, device ID), sealed under `STORE_PASSPHRASE`.
Keep it on a persistent volume. Wiping it means a new login, i.e. a new device, which can't decrypt messages the old one received.

## Device verification

The bot sets up cross-signing by itself and signs its device, so clients don't warn about its messages. The account must not already have cross-signing keys, for example from logging in to it with another client: the bot can't sign itself with keys it doesn't hold, and clients keep warning.

The private keys live in `store/`, so a new device can't sign itself and the warning returns. To avoid that, set `RECOVERY_PASSPHRASE`. On start, the bot stores the keys on the server encrypted under it, along with a server-side backup of room keys, and a later new device fetches them back. Keep it stable and treat it like a password: whoever has it and access to the account can sign devices as the bot. A recovery key or passphrase set up from another client works too, as long as secret storage holds the keys.

## Cluster access

The bot talks to Kubernetes with the in-cluster service account, or the local kubeconfig when run outside the cluster, and only reads:

- `!ci` lists PipelineRuns in `TEKTON_NAMESPACE`, linking to the Tekton dashboard.
- Each run's start is posted to `OPS_ROOM`, and the message is edited into the result when it ends; since clients usually don't notify on edits, a failure also gets a reply with the last log lines of the failed step. Which runs have a start message is kept in `store/`, so a run that outlives the bot, like the bot's own release, still gets its message edited after a restart. Runs that start and end while the bot is down aren't posted.
- `!tofu` shows the pending plan of the `TOFU_TERRAFORM` Terraform in `TOFU_NAMESPACE`, and the `kubectl` command to approve it. Applying is left to whoever runs that command. Every `TOFU_POLL_MINUTES` the plan is checked: a pending one fires a `TofuDrift` alert with the plan, once its readable text is stored, and applying it resolves the alert.
- `!kyverno` lists the `fail` and `error` results (an error means the policy couldn't be evaluated there, so it isn't enforced either) in Kyverno's PolicyReports and ClusterPolicyReports, which cover audit-mode policies and background scans. The `KyvernoPolicyFailure` alert comes from a vmalert rule on kube-state-metrics (the same results), not from the bot.
- Stuck, OOM-killed and Pending pods aren't checked here either: vmalert rules on kube-state-metrics alert on them. `!debug` builds kubsage's input from those rule alerts' labels and their `reason` or `message` annotation.
- `!cilium` lists the CiliumNetworkPolicies and CiliumClusterwideNetworkPolicies whose `Valid` condition is `False`. Cilium skips such a policy entirely, so it enforces nothing, while kube-apiserver and Flux accept it (e.g. empty `ingress: []`/`egress: []`, which looks like default deny). The `CiliumPolicyInvalid` alert comes from a vmalert rule on kube-state-metrics, not from the bot.
- The pending tofu plan (`TofuDrift`) is the bot's only own alert, with `severity: warning`, until the vmalert rule of the same name has fired on a real plan. It goes to Alertmanager like the rules' (`POST /api/v2/alerts`), so it's grouped, repeated and silenced the same way and comes back through the webhook below. The bot keeps what its poll sees in memory: a new alert is sent at once, and everything firing is resent every minute, each time ending 5 minutes ahead, so an alert the bot stops sending ends by itself instead of firing forever. That's also how a fixed one resolves, within 5 minutes: one that flaps back sooner (an image pull retrying, a crash loop's short runs) stays one alert, as Alertmanager merges overlapping ones. After a restart the poll checks again, and Alertmanager doesn't post again what was still firing. A failed send is only logged: the next resend carries it.
- With `ALERTS_TOKEN` set, rule alerts come from Alertmanager's webhook on `POST /webhook`. Alertmanager groups, deduplicates, repeats and silences them; the bot only posts. Each group is one message: its first notification and each reminder (`repeat_interval`) are a new message, every other change (an alert joins, some or all resolve) edits it, and the message starts with its state: 🔴 **Firing:** (critical), 🟠 (warning), 🔵 (any other severity), or 🟢 **Resolved:**, the only emoji in it. Which message belongs to which group is kept in memory only, so after a restart a group's next change is a new message. The bot answers only once Matrix took the message, so a failed post gets a 500 and Alertmanager retries it. Each message records its group's labels for `!debug`. The token is checked in constant time before the body is read; the port should also accept only Alertmanager in its network policy.
- vmalert's always-firing `Watchdog` gets its own Alertmanager route, to `POST /watchdog`, and is never posted: when none arrives for `ALERT_WATCHDOG_MINUTES`, the bot posts that the alerting pipeline is silent (vmalert, GreptimeDB, Alertmanager or the network between them is down), and resolves it when the Watchdog is back. A restart starts the wait afresh.
- `!problems` lists every alert Alertmanager has that isn't silenced or inhibited, the rules' and the bot's own.

## kubsage

[kubsage](https://github.com/dnnnvx/kubsage) explains problems and answers questions from the infra docs, with a small local model. It's asked on demand, never on every alert: repeats during the night would keep the model busy for nothing.

- `!debug [n]`, sent in an alert message's thread or as a reply to it, asks kubsage what's wrong. A message is one Alertmanager group whose alerts change while it's edited, so the event carries only the group's labels, in an extra content key (`net.casasulgorgo.alert-group`, end-to-end encrypted like the text), and `!debug` asks Alertmanager which of the group's alerts fire now: one is diagnosed, several are listed oldest first and `!debug <n>` picks one (resolved alerts aren't numbered). The diagnosis starts with the alert's name, so a pick a resolve shifted is obvious. kubsage can diagnose the bot's own checks (their `kubbot_debug` annotation carries what it needs, as JSON) and rule alerts with `namespace`, `pod` and `container` labels and a `reason` label or annotation. No state in the bot, so it works after a restart. Only the bot's own events are trusted: anyone in the room could post a message with that key.
- `!ask <question>` answers from the docs.
- The answer goes in the command's thread, or is a plain reply when the command isn't in one: some clients (Element X on iOS) can't open threads, so the bot only uses one you started. It is one message, edited with a line per step (`queued`, `asking the model…`, then the answer or why there is none). Each edit carries the whole text, so a lost edit is fixed by the next one. The text is plain, with an empty mention list, so an `@room` in the model's output pings nobody.
- When kubsage's queue is full the reply says it's busy; nothing is retried.

Each feature can be switched off with `DISABLED_FEATURES`: its commands are gone (from `!help` too), its alerts don't run, and it needs no permissions. `!problems` lists only what the enabled ones watch.

| Feature | What | Service account needs |
|---------|------|-----------------------|
| `tekton` | `!ci`, CI run posts | in `TEKTON_NAMESPACE`: `get`, `list`, `watch` on `pipelineruns` (`tekton.dev`), `list` on `taskruns` (`tekton.dev`), `get` on `pods/log` |
| `tofu` | `!tofu`, pending plan posts | in `TOFU_NAMESPACE`: `get` on `terraforms` (`infra.contrib.fluxcd.io`) and `configmaps` |
| `kyverno` | `!kyverno` | cluster-wide: `list` on `policyreports` and `clusterpolicyreports` (`wgpolicyk8s.io`) |
| `cilium` | `!cilium` | cluster-wide: `list` on `ciliumnetworkpolicies` and `ciliumclusterwidenetworkpolicies` (`cilium.io`) |

Failure logs are posted as they are: a step that prints a secret puts it in the room's history.

## Health probes

- `GET /health/live`: 503 once syncing has been failing for 5 minutes, so Kubernetes restarts a bot stuck on an unrecoverable error. Always 200 before the first sync.
- `GET /health/ready`: 200 once the first sync is done and the last one succeeded within 2 minutes.

A failed sync is logged and retried; HTTP requests are retried up to 5 times on network errors.

```yaml
livenessProbe:
  httpGet: { path: /health/live, port: 8080 }
  periodSeconds: 30
readinessProbe:
  httpGet: { path: /health/ready, port: 8080 }
  periodSeconds: 10
```

## Run locally

```bash
mkdir -p data
DATA_DIR=./data MATRIX_HOMESERVER=https://matrix.casasulgorgo.net \
  STORE_PASSPHRASE=… MATRIX_USER=… MATRIX_PASSWORD=… cargo run
```

`cargo fmt`, `clippy` and the tests run in the pre-commit hook (`.githooks/pre-commit`), not in the image build.
The nix dev shell enables it; otherwise run `git config core.hooksPath .githooks`.

## Layout

| File | Role |
|------|------|
| `src/main.rs` | startup and sync loop |
| `src/config.rs` | environment configuration |
| `src/session.rs` | login and session persistence |
| `src/health.rs` | liveness and readiness probes |
| `src/receiver.rs` | Alertmanager's webhook (`/webhook`, `/watchdog`), with bearer-token auth: one message per group |
| `src/alertmanager.rs` | Alertmanager's API: sending the bot's own alerts, and listing them all for `!problems` |
| `src/handlers.rs` | Matrix event handlers (invites, messages) |
| `src/cluster.rs` | Kubernetes access shared by commands and alerts |
| `src/alerts.rs` | posts CI runs to the ops room; runs the bot's own checks and sends what they find to Alertmanager |
| `src/problems.rs` | the bot's own alerts (the pending tofu plan) and the `!problems` list |
| `src/firing.rs` | the bot's own alerts: identity, what's firing, and Alertmanager's format |
| `src/kubsage.rs` | kubsage client: a request in, its NDJSON answer out as typed events |
| `src/answer.rs` | kubsage's answer as one message (in a thread or a reply), edited per event |
| `src/commands/` | command registry, parsing and dispatch, one module per command |

## Adding a command

Create `src/commands/<name>.rs`, modelled on `ping.rs`:

```rust
use super::{Command, Ctx, Reply, Run};

pub const COMMAND: Command = Command {
    name: "echo",
    usage: "!echo <text>",
    summary: "repeat the text back",
    ops_only: false,
    feature: None,
    run: Run::Text(|ctx| Box::pin(run(ctx))),
};

async fn run(ctx: Ctx) -> Reply {
    anyhow::ensure!(!ctx.args.is_empty(), "usage: `!echo <text>`");
    Ok(ctx.args)
}
```

Then declare it with `mod <name>;` in `src/commands/mod.rs` and add it to `ALL`; `!help` picks it up automatically.
A command that shows cluster state sets `ops_only: true`; one that belongs to a feature sets `feature: Some(Feature::…)` so `DISABLED_FEATURES` turns it off.
The command gets the room, raw arguments, cluster access, the kubsage client and the thread or message it replies to (`Anchor`) through `Ctx`; an `Err` is logged and reported to the sender.
A command answering with kubsage uses `Run::Answer` and returns its event stream instead of text (see `ask.rs`).
Each command runs in its own task, so slow ones don't hold up the bot.

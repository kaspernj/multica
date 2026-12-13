# Signed Rampway deployment completion

Multica can resume the agent that admitted a Rampway deployment. The receiver
and dispatcher binding routes are disabled when
`MULTICA_RAMPWAY_COMPLETION_SCOPES` is absent.

## Operator configuration

Set the variable on the Multica control plane through its private deployment
configuration. Its JSON value maps stable scope names to objects with these fields.

| Field | Value |
| --- | --- |
| `project`, `stage` | Exact Rampway project and stage configured on the emitting mount |
| `workspaceId`, `projectId` | Multica workspace and project UUIDs allowed to bind deployments |
| `signingSecret` | Per-mount Rampway webhook secret of at least 32 bytes |
| `bindingToken` | Separate per-scope dispatcher bearer of at least 32 bytes |

Configure a scope for each mount. Supply the signing secret to the mount's
`completionWebhook` configuration and the binding token to its trusted dispatcher.
Preserve the scope name across secret rotation so pending receipts and established
associations remain reachable.

## Dispatcher contract

After a scoped Rampway deployment admission, record the returned run ID together
with the original Multica task ID. Send `POST /api/webhooks/rampway/{scope}/binding`
with the bearer and a JSON object containing `runId`, `project`, `stage`,
`revision` and `sourceTaskId`. Use the full requested Git revision. The source
must be a started issue run of the current delivery owner in the configured
Multica project. Multica derives the destination issue and owner from this task.
Once the binding is stored, a review assignment does not change its destination.

The trusted dispatcher should persist the original task ID and admission intent
before submitting to Rampway. Recover a lost admission response using the
original Rampway idempotency key and retry the same binding until HTTP 204.
HTTP 409 means the run belongs to a different association or the source owner
is unavailable. Record and escalate that conflict through the delivery issue.

## Producer contract

Configure Rampway to send to `POST /api/webhooks/rampway/{scope}` over HTTPS.
Multica authenticates the raw bytes with `X-Hub-Signature-256` and checks that
both delivery headers match the event ID. A 204 acknowledges a durable receipt.
Binding and receipt can arrive in either order. The continuation uses the
matching project, stage, run ID and requested revision, and records the receipt
ID and original task ID in the issue run. Redelivery preserves a single
continuation for each bound run.

Workspace deletion removes its receipts, including deliveries that never bound,
then its bindings before deleting the linked tasks. A stale webhook configuration
receives HTTP 404 after that workspace has been deleted.

During rollout, confirm the emitted receipt, bound original task and queued
continuation once. The continuing owner reads the exact Rampway run and active
revision and runs the scoped live smoke checks.

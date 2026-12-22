# Distributed Channels deployment

Status — Implemented for Service control and worker roles.

Channels supports one or more Service control processes and one or more workers sharing the Service PostgreSQL database. An all-in-one Service process uses the same App code and configuration. Control processes own channel listeners and delivery scheduling. Workers execute Agents and can read channel history and send replies without opening listeners.

Service 1.2.0 runs App startup in both roles and organization sweeps on control and all-in-one processes. Earlier Channels releases started listeners and recovered interrupted sends during every App startup. Control sweeps now start listeners, and send recovery follows each recorded attempt's deadline. [Service App deployment contract](https://github.com/converge-ai-labs/agent-foundation/blob/388064a09b55124160143e6cf57dac1d74dfb4f2/docs/a13n-service/app-plugins.md#deploy-app-plugins) · [Channels startup](../src/a13n_channels/app.py) · [Delivery](../src/a13n_channels/delivery.py)

## GitHub App ingress

Forward only `POST /api/v1/app-webhooks/saurlax.channels/github-app/{channel_id}` for each configured channel through the HTTPS reverse proxy or tunnel to any control or all-in-one replica. Use the exact path from Console. Keep Console, business APIs and other webhook paths private. Preserve the original request bytes, `X-Hub-Signature-256` and `X-GitHub-Event`. Channels accepts bodies up to 2 MiB, subject to the Service and proxy limits.

The handler verifies the [GitHub signature](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries), account, workspace, organization policy and installation ID. Handled events require a matching integer installation ID. Pings and unsupported events may omit the installation object. It returns 202 after committing a new message and any matching delivery, or 204 for a ping, duplicate or ignored event. The delivery sweep schedules Agent runs. Replicas share deduplication through PostgreSQL. GitHub App accounts need no listener lease or session affinity.

## Listener ownership

App startup initializes per-process resources and tool factories. The organization sweep starts one supervisor on each admitted control process. The supervisor reconciles eligible accounts and claims their listener leases. The supervisor runs connectors as Service-managed tasks and closes them on shutdown. Worker startup supplies the tool runtime without claiming or opening listeners. This uses Service's existing control-only sweep boundary with no Channels environment variable.

Each outbound listener has one renewable PostgreSQL lease. Each acquisition records an ownership token and an expiry based on database time. The owner tracks the credential generation of its connection. The owner renews independently of the organization scan so a busy scan cannot expire live connections. Renewal checks that the organization still enables Channels and that the workspace and account remain valid. On an explicit release, close the connection before releasing the lease. After uncertain renewal, stop the local connector within its last confirmed lease window and let the lease expire. Publish connection status with the ownership token so Console can read the current status from any control replica.

Before committing an event or advancing a cursor, validate the lease token and credential generation in the same transaction as ingestion. A connector that has lost ownership cannot advance the cursor or queue work. Retain stable event identifiers so replay after takeover is safe. Continue using the existing organization delivery sweep and destination ordering to submit Runs.

## Replies across processes

Separate the ability to send a reply from the ability to listen. Replies that use a fresh provider request can run in the caller's process after the existing account and Run authorization checks. For example, MQTT publishes a reply through a fresh broker connection. QQ already constructs its send client without opening a listener. This keeps rich QQ payloads in the process that can read them from the Agent environment. [MQTT reply](../src/a13n_channels/channels/mqtt.py) · [Channels replies](../src/a13n_channels/app.py)

WeCom replies use the active bot socket. Channels extends the existing send ledger with a queued state for replies that require the listener, keyed by the existing delivery and tool-call identifiers. Persist the addressable source and send intent, and resolve credentials and private reply context at dispatch. The control process holding the account lease claims the send, checks current account and route eligibility and the originating execution authority, then uses its socket. The worker waits within the tool's deadline for the stored outcome. Delivery failure notices that require a listener use the same dispatch path. The current Console QQ and Weixin reply APIs use fresh provider requests. [WeCom reply](../src/a13n_channels/channels/wecom.py) · [Reply tool](../src/a13n_channels/tools.py)

A successor can claim an unstarted request if its deadline and authority still permit it. Persist the attempt before provider I/O and accept a result only from that attempt. Once I/O may have started, a lost acknowledgement leaves the send unconfirmed and a retry reads that outcome. Recovery is scoped to expired attempts so restarting one process cannot settle another process's live send.

## Verification

The PostgreSQL regression suite covers lease contention, expired ownership, and cursor fencing using the existing connector test. Run the split-role acceptance check with actual Service processes on a shared PostgreSQL and Redis instance and a local WebSocket peer. Check that only one control holds the connection, a separate worker receives the brokered reply result, control failover takes over the connection, and disabling the organization closes it.

Validate a real WeCom account against the split topology separately from CI.

Build one [Service image with the Channels wheel](development.md#build-a-deployment-image) for every role. Drain the previous Channels processes, apply the App schema changes through Service migrations, and start the new control and worker processes with the same image. Existing accounts, message history, send receipts and legacy route authority are preserved.

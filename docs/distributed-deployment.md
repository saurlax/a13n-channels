# Distributed Channels deployment

Status — Proposed.

Channels should support one or more Service control processes and one or more workers sharing the Service PostgreSQL database. An all-in-one Service process should use the same App code and configuration. Control processes own channel listeners and delivery scheduling. Workers execute Agents and can read channel history and send replies without opening listeners.

The pinned Service runs App startup in both roles and organization sweeps on control and all-in-one processes. Channels currently starts listeners and recovers interrupted sends during every App startup. Consequently, multiple processes can open the same bot connection and a worker restart can mark another process's active sends as unconfirmed. [Service App deployment contract](https://github.com/converge-ai-labs/agent-foundation/blob/2746cecd6c920ee683bc545f6c63df46285dd6c8/docs/a13n-service/app-plugins.md#deploy-app-plugins) · [Channels startup](../src/a13n_channels/app.py) · [Delivery](../src/a13n_channels/delivery.py)

## Listener ownership

Initialize per-process resources and tool factories in App startup. Register a bounded organization sweep to reconcile listener ownership. The sweep claims eligible accounts and hands their connections to a supervisor on the same process. The supervisor runs connectors as Service-managed tasks and closes them on shutdown. Worker startup supplies the tool runtime without claiming or opening listeners. This uses Service's existing control-only sweep boundary with no Channels environment variable.

Store one renewable PostgreSQL lease per account. Each acquisition records an ownership token, a credential generation and an expiry based on database time. The owner renews independently of the organization scan so a busy scan cannot expire live connections. Renewal checks that the organization still enables Channels and that the workspace and account remain valid. On an explicit release, close the connection before releasing the lease. After uncertain renewal, stop the local connector within its last confirmed lease window and let the lease expire. Publish connection status with the ownership token so Console can read the current status from any control replica.

Before committing an event or advancing a cursor, validate the lease token and credential generation in the same transaction as ingestion. A connector that has lost ownership cannot advance the cursor or queue work. Retain stable event identifiers so replay after takeover is safe. Continue using the existing organization delivery sweep and destination ordering to submit Runs.

## Replies across processes

Separate the ability to send a reply from the ability to listen. Replies that use a fresh provider request can run in the caller's process after the existing account and Run authorization checks. For example, MQTT currently looks up a local connector object but publishes through a new broker connection. QQ already constructs its send client without opening a listener. This keeps rich QQ payloads in the process that can read them from the Agent environment. [MQTT reply](../src/a13n_channels/channels/mqtt.py) · [Channels replies](../src/a13n_channels/app.py)

WeCom replies use the active bot socket. Extend the existing send ledger with a queued state for replies that require the listener, keyed by the existing delivery and tool-call identifiers. Persist the addressable source and send intent, and resolve credentials and private reply context at dispatch. The control process holding the account lease claims the send, checks current account and route eligibility and the originating execution authority, then uses its socket. The worker waits within the tool's deadline for the stored outcome. Console sends and delivery failure notices that require a listener use the same dispatch path. [WeCom reply](../src/a13n_channels/channels/wecom.py) · [Reply tool](../src/a13n_channels/tools.py)

A successor can claim an unstarted request if its deadline and authority still permit it. Persist the attempt before provider I/O and accept a result only from that attempt. Once I/O may have started, a lost acknowledgement leaves the send unconfirmed and a retry reads that outcome. Replace the global startup reset with recovery scoped to expired attempts so restarting one process cannot settle another process's live send.

## Implementation and verification

1. Prove the control-only lifecycle on the pinned Service with one control and one worker. Verify that a sweep can start a Service-managed listener that outlives the callback and shuts down with the process. Verify that worker tools still initialize. This determines whether the current App hook is sufficient before changing the Service contract.
2. Add account leases, shared status and fenced ingestion. Exercise two control processes competing for one account, takeover from a persisted cursor, and organization disablement while listening.
3. Split reply transports and wire the listener-bound send path. Verify one reply from a separate worker, a worker restart during an active send, and control failure after provider I/O begins. Extend the existing delivery and connector tests to cover these regressions. Validate socket handoff once with a real WeCom account outside default CI.

Apply App schema changes through Service PostgreSQL migrations before rollout. Drain the previous Channels version before starting replicas with lease ownership, since older listeners can still open a connection without a lease. Preserve existing accounts, message history and send receipts. Publish supported deployment topologies after the split-role and takeover checks pass.

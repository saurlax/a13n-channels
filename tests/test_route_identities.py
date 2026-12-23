import asyncio
import json
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from a13n_harness.plugin_factories import build_harness_plugin_factory_catalog
from a13n_service.infra.errors import ServiceError
from a13n_service.infra.http import install_error_envelope
from a13n_service.infra.tasks import Tasks
from a13n_service.runs.schemas import Message, NewThread
from a13n_service.tenancy.access import Access
from a13n_service.tenancy.authorize import BUILT_IN_ROLES, Grant, Principal, WorkspaceScope, allowed_verbs
from fastapi import FastAPI
from test_delivery_routes import incoming, mock_submit, prompt_name, rule, store_for

from a13n_channels import app, delivery, replies
from a13n_channels.database import QuerySession
from a13n_channels.delivery import Deliveries
from a13n_channels.replies import Replies, reply_generation
from a13n_channels.routing import Route, SenderIdentities, Source, select_route


def test_route_api_delegates_only_effective_workspace_subsets_and_freezes_ceiling(channel_storage, published_agent):
    async def exercise():
        org = "org_0123456789abcdef9123"
        workspace = "ws_0123456789abcdef9123"
        other = "ws_0123456789abcdef9124"
        scope = WorkspaceScope(org, workspace)
        store = store_for(channel_storage)
        editor = Principal("editor", "user", (Grant(org, None, BUILT_IN_ROLES["builder"]),))
        authenticator = SimpleNamespace(authenticate=AsyncMock(return_value=SimpleNamespace(principal=editor)))
        runtime = SimpleNamespace(
            storage=channel_storage,
            keys=store.keys,
            tasks=Tasks(),
            access=Access(authenticator, BUILT_IN_ROLES),
            plugins=build_harness_plugin_factory_catalog(plugin_keys=(app.APP_ID, "saurlax.channels.delivery")),
            apps=SimpleNamespace(require=lambda app_id: app_id),
        )
        await store.query(
            "INSERT INTO organizations (id, name, settings) VALUES (?, 'Org', CAST(? AS jsonb))",
            org,
            json.dumps({"app_plugins": {"enabled": [app.APP_ID]}}),
        )
        for ws in (workspace, other):
            await store.query("INSERT INTO workspaces (id, organization_id, name) VALUES (?, ?, 'Workspace')", ws, org)
        for identity, role, ws in (
            ("editor", "builder", None),
            ("inherited-admin", "admin", None),
            ("inherited-runner", "runner", None),
            ("workspace-builder", "builder", workspace),
            ("viewer", "viewer", workspace),
            ("foreign", "builder", other),
            ("bot", "runner", workspace),
            ("foreign-bot", "runner", other),
        ):
            bot = identity.endswith("bot")
            await store.query(
                "INSERT INTO principals (id, kind, name, email, home_workspace_id, description) VALUES (?, ?, ?, ?, ?, ?)",
                identity,
                "service_account" if bot else "user",
                identity,
                None if bot else f"{identity}@example.com",
                ws if bot else None,
                "Service" if bot else None,
            )
            await store.query(
                "INSERT INTO grants (id, organization_id, workspace_id, principal_id, role, created_by_id) VALUES (?, ?, ?, ?, ?, 'editor')",
                identity,
                org,
                ws,
                identity,
                role,
            )
        await store.query(
            "INSERT INTO principals (id, kind, name, email) VALUES ('oidc', 'user', 'OIDC', 'oidc@example.com')"
        )
        await store.query(
            "INSERT INTO oidc_grants (id, principal_id, provider_id, organization_id, role) VALUES ('oidc', 'oidc', 'provider', ?, 'runner')",
            org,
        )
        for channel in ("channel", "another"):
            await store.query(
                "INSERT INTO @qq_accounts VALUES (?, ?, ?, ?, ?, 'credentials', 1)",
                channel,
                org,
                workspace,
                channel,
                channel,
            )
        definition = app.definition()
        api = FastAPI()
        api.state.runtime = runtime
        api.include_router(definition.routers[0])
        install_error_envelope(api)
        base = "/api/v1/apps/saurlax.channels"
        async with (
            AsyncExitStack() as stack,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api), base_url="http://service", headers={"X-Workspace-ID": workspace}
            ) as client,
        ):
            await definition.startup(runtime, stack)
            result = await client.get(f"{base}/route-identities")
            assert result.status_code == 200
            assert {item["id"]: item["can_delegate"] for item in result.json()} == {
                "editor": True,
                "inherited-admin": False,
                "inherited-runner": True,
                "workspace-builder": True,
                "viewer": False,
                "bot": True,
                "oidc": True,
            }
            body = rule(
                "Two QQ accounts", "agent", ("channel", "private", "*"), ("another", "private", "*")
            ).model_dump()
            for identity in ("inherited-admin", "viewer", "foreign", "foreign-bot"):
                body["sender_identities"] = {"default_principal_id": identity}
                assert (await client.post(f"{base}/routes", json=body)).status_code == 403
            body["sender_identities"] = {
                "default_principal_id": "editor",
                "senders": {"channel": {"runner": "inherited-runner", "automation": "bot"}},
            }
            authenticator.authenticate.return_value = SimpleNamespace(principal=replace(editor, confinement=scope))
            assert (await client.post(f"{base}/routes", json=body)).status_code == 403
            authenticator.authenticate.return_value = SimpleNamespace(principal=editor)
            body["execution_verbs"] = {"inherited-runner": ["read", "run", "write", "admin"]}
            result = await client.post(f"{base}/routes", json=body)
            assert result.status_code == 201, result.text
            assert "execution_verbs" not in result.json()
            (route,) = await store.routes(workspace)
            assert route.execution_verbs == {
                "editor": BUILT_IN_ROLES["builder"],
                "inherited-runner": BUILT_IN_ROLES["runner"],
                "bot": BUILT_IN_ROLES["runner"],
            }
            for channel in ("channel", "another"):
                await store.receive(
                    incoming(f"default-{channel}").model_copy(update={"channel_id": channel}), "credentials"
                )
            await store.receive(incoming("override", "runner"), "credentials")
            jobs = await store.query("SELECT * FROM @channel_deliveries ORDER BY sequence")
            assert [job["execution_principal_id"] for job in jobs] == ["editor", "editor", "inherited-runner"]
            await store.query("DELETE FROM grants WHERE id = 'inherited-runner'")
            await store.query(
                "INSERT INTO grants (id, organization_id, principal_id, role, created_by_id) VALUES ('elevated', ?, 'inherited-runner', 'admin', 'editor')",
                org,
            )
            (account,) = await store.query("SELECT * FROM @channel_accounts WHERE id = 'channel'")
            actor = await Deliveries(store, runtime, AsyncMock()).actor(
                "inherited-runner", account, ceiling=route.execution_verbs["inherited-runner"]
            )
            assert allowed_verbs(actor, scope) == BUILT_IN_ROLES["runner"]
            assert not allowed_verbs(actor, WorkspaceScope(org, other))
            assert (await client.put(f"{base}/routes/{route.id}", json=body)).status_code == 403
            body["sender_identities"]["senders"]["channel"].pop("runner")
            assert (await client.put(f"{base}/routes/{route.id}", json=body)).status_code == 200
            (revised,) = await store.routes(workspace)
            assert revised.binding_id != route.binding_id
            assert revised.delivery_principal(jobs[-1], "runner") is None
            assert {row["status"] for row in await store.query("SELECT status FROM @channel_deliveries")} == {"stopped"}

    asyncio.run(exercise())


def test_mapped_deliveries_retry_and_reuse_threads_by_principal(channel_storage, monkeypatch, published_agent):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'Bot', 'bot', 'credentials', 1)"
        )
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        body = rule("Mapped", "ag_012345678901234567890123456789ab", ("channel", "group", "*"))
        body.sender_identities = SenderIdentities(
            default_principal_id="owner", senders={"channel": {"guest": "runner"}}
        )
        route = await store.save_route(
            "workspace",
            "route",
            body,
            principal_id="owner",
            create=True,
            execution_verbs={"owner": BUILT_IN_ROLES["builder"], "runner": BUILT_IN_ROLES["runner"]},
        )
        for name, sender in (("one", "friend"), ("two", "guest"), ("three", "another")):
            await store.receive(
                incoming(name, "room").model_copy(update={"kind": "group", "sender_id": sender}), "credentials"
            )
        worker = Deliveries(store, SimpleNamespace(storage=None), AsyncMock())
        monkeypatch.setattr(worker, "has_context_activity", AsyncMock(return_value=True))
        monkeypatch.setattr(worker, "actor", AsyncMock(side_effect=lambda principal, account, **kwargs: principal))
        attempts = []

        async def create(_runtime, actor, _workspace, message, *, request_key):
            assert message.delivery == "next_run"
            attempts.append((actor, prompt_name(message), request_key))
            if len(attempts) == 1:
                raise ServiceError("unavailable", "Try again")
            return SimpleNamespace(
                thread=SimpleNamespace(id=f"thread-{actor}"), entry=SimpleNamespace(id="entry")
            ), True

        async def append(_runtime, actor, _workspace, thread_id, message, *, request_key):
            assert message.delivery == "next_run"
            assert (actor, thread_id, prompt_name(message)) == ("owner", "thread-owner", "three")
            return SimpleNamespace(thread=SimpleNamespace(id=thread_id), entry=SimpleNamespace(id="later")), True

        mock_submit(monkeypatch, create, append)
        for name in ("one", "two", "one", "three"):
            (job,) = await store.query("SELECT * FROM @channel_deliveries WHERE message_id = ?", name)
            await worker.advance(job, account, [route])
        assert [(actor, message) for actor, message, _ in attempts] == [
            ("owner", "one"),
            ("runner", "two"),
            ("owner", "one"),
        ]
        assert attempts[0] == attempts[2]
        assert {row["thread_id"] for row in await store.query("SELECT thread_id FROM @channel_threads")} == {
            "thread-owner",
            "thread-runner",
        }

    asyncio.run(exercise())


@pytest.mark.parametrize("call_id", ["run-failure", "tool-call"])
def test_pending_listener_reply_uses_sender_mapping_and_live_grants(channel_storage, monkeypatch, call_id):
    async def exercise():
        store = store_for(channel_storage)
        org, workspace = f"reply-org-{call_id}", f"reply-workspace-{call_id}"
        await store.query(
            "INSERT INTO organizations (id, name, settings) VALUES (?, 'Org', CAST(? AS jsonb))",
            org,
            json.dumps({"app_plugins": {"enabled": [app.APP_ID]}}),
        )
        await store.query(
            "INSERT INTO workspaces (id, organization_id, name) VALUES (?, ?, 'Workspace')", workspace, org
        )
        await store.query(
            "INSERT INTO @connector_accounts VALUES ('channel', ?, ?, 'Bot', 'slack', 'bot', 'credentials', '')",
            org,
            workspace,
        )
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        (stored,) = await store.query("SELECT * FROM @connector_accounts")
        body = rule("Reply route", "agent", ("channel", "private", "*"))
        body.sender_identities = SenderIdentities(
            default_principal_id="default", senders={"channel": {"user": "chosen"}}
        )
        await store.save_route(
            workspace,
            "route",
            body,
            principal_id="editor",
            create=True,
            execution_verbs={"default": BUILT_IN_ROLES["runner"], "chosen": BUILT_IN_ROLES["runner"]},
        )
        await store.receive_connector(stored, incoming("message"), None, None)
        await store.query(
            "UPDATE @channel_deliveries SET status = ?", "failed" if call_id == "run-failure" else "submitted"
        )
        await store.query(
            """INSERT INTO @channel_sends (delivery_id, call_id, status, text, generation, run_id, run_attempt_id, expires_at)
               SELECT id, ?, 'queued', 'reply', ?, 'run', 'attempt', clock_timestamp() + interval '60 seconds'
               FROM @channel_deliveries""",
            call_id,
            reply_generation(account),
        )
        run = SimpleNamespace(
            status="running",
            current_attempt_id="attempt",
            organization_id=org,
            workspace_id=workspace,
            principal_id="chosen",
            agent_id="agent",
            authority={
                "principal_id": "chosen",
                "organization_id": org,
                "workspace_id": workspace,
                "verbs": ("read", "run"),
            },
        )
        lookup = AsyncMock(return_value=run)

        @asynccontextmanager
        async def short_session(_storage):
            yield SimpleNamespace(get=lookup)

        grants = BUILT_IN_ROLES["runner"]

        async def principal(_session, _access, identity, *, confinement):
            assert identity == "chosen"
            return Principal(identity, "user", (Grant(org, workspace, grants),), confinement)

        monkeypatch.setattr(replies, "short_session", short_session)
        monkeypatch.setattr(replies, "principal_for", principal)
        pending = Replies(store, SimpleNamespace(storage=None, access=None))
        reply = await pending.next_reply(account)
        await pending.authorize_reply(account, reply)
        assert lookup.await_count == (0 if call_id == "run-failure" else 1)
        grants = BUILT_IN_ROLES["viewer"]
        with pytest.raises(ServiceError, match="cannot perform"):
            await pending.authorize_reply(account, reply)
        body.sender_identities = SenderIdentities(default_principal_id="default")
        await store.save_route(
            workspace,
            "route",
            body,
            principal_id="editor",
            create=False,
            execution_verbs={"default": BUILT_IN_ROLES["runner"]},
        )
        with pytest.raises(ServiceError, match="no longer authorizes"):
            await pending.authorize_reply(account, reply)

    asyncio.run(exercise())


def test_explicit_default_never_grants_github_access(channel_storage):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @github_accounts VALUES ('gh', 'org', 'workspace', 'GitHub', 'github_app', 'bot', '{}', '')"
        )
        body = rule("GitHub", "agent", ("gh", "*", "*"))
        body.sources = [Source(channel_id="gh", kind="*", conversation_id="*", repository="Owner/Repo")]
        body.sender_identities = SenderIdentities(default_principal_id="owner")
        verbs = {"owner": BUILT_IN_ROLES["builder"], "runner": BUILT_IN_ROLES["runner"]}
        with pytest.raises(ServiceError, match="specific GitHub senders"):
            await store.save_route(
                "workspace", "gh", body, principal_id="owner", create=True, execution_verbs={"owner": verbs["owner"]}
            )
        body.sender_identities = SenderIdentities(default_principal_id="owner", senders={"gh": {"Alice": "runner"}})
        route = await store.save_route(
            "workspace", "gh", body, principal_id="owner", create=True, execution_verbs=verbs
        )
        assert select_route([route], "gh", "issue", "owner/repo#7", sender_id="ALICE") == route
        assert route.execution_principal("gh", "issue", "ALICE") == "runner"
        assert select_route([route], "gh", "issue", "owner/repo#7", sender_id="bob") is None
        assert select_route([route], "gh", "issue", "owner/other#7", sender_id="alice") is None

    asyncio.run(exercise())


def test_source_reordering_preserves_binding_deliveries_and_threads(channel_storage):
    async def exercise():
        store = store_for(channel_storage)
        for channel in ("channel", "second"):
            await store.query(
                "INSERT INTO @qq_accounts VALUES (?, 'org', 'workspace', 'QQ', ?, 'credentials', 1)", channel, channel
            )
        body = rule(
            "Original",
            "agent",
            ("channel", "private", "one"),
            ("second", "private", "two"),
            ("channel", "private", "three"),
        )
        body.sender_identities = SenderIdentities(default_principal_id="owner")
        verbs = {"owner": BUILT_IN_ROLES["runner"]}
        saved = await store.save_route("workspace", "route", body, "owner", True, execution_verbs=verbs)
        await store.receive(incoming("pending", "one"), "credentials")
        await store.query(
            "INSERT INTO @channel_threads VALUES (?, 'channel', 'channel', 'private', 'one', 'retained')",
            saved.binding_id,
        )
        a, b, c = body.sources
        reordered = body.model_copy(update={"name": "Renamed", "sources": [a, c, b]})
        revised = await store.save_route("workspace", "route", reordered, "owner", False, execution_verbs=verbs)
        assert revised.binding_id == saved.binding_id
        assert (await store.query("SELECT status FROM @channel_deliveries"))[0]["status"] == "queued"
        assert (await store.query("SELECT thread_id FROM @channel_threads"))[0]["thread_id"] == "retained"

    asyncio.run(exercise())


def test_sender_mapping_requires_covered_account(channel_storage):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('a', 'org', 'workspace', 'QQ A', 'bot-a', 'credentials', 1)"
        )
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('b', 'org', 'workspace', 'QQ B', 'bot-b', 'credentials', 1)"
        )
        await store.query(
            "INSERT INTO @github_accounts VALUES ('gh', 'org', 'workspace', 'GitHub', 'github_app', 'bot', '{}', '')"
        )
        body = rule("Scoped", "agent", ("a", "private", "*"))
        body.sender_identities = SenderIdentities(senders={"b": {"user": "owner"}})
        verbs = {"owner": BUILT_IN_ROLES["runner"]}
        with pytest.raises(ServiceError) as rejected:
            await store.save_route("workspace", "route", body, "owner", True, execution_verbs=verbs)
        assert rejected.value.details["field"] == "sender_mapping_account"
        body.sources = [Source(channel_id="*", kind="*", conversation_id="*")]
        await store.save_route("workspace", "route", body, "owner", True, execution_verbs=verbs)
        body.sender_identities = SenderIdentities(senders={"gh": {"user": "owner"}})
        with pytest.raises(ServiceError, match="covering every sender mapping account"):
            await store.save_route("workspace", "route", body, "owner", False, execution_verbs=verbs)
        body.sources.append(Source(channel_id="gh", kind="issue", conversation_id="*", repository="owner/repo"))
        await store.save_route("workspace", "route", body, "owner", False, execution_verbs=verbs)

    asyncio.run(exercise())


@pytest.mark.parametrize("phase", ["wake", "fresh", "retry"])
def test_rebinding_before_acceptance_stops_stale_submission(channel_storage, published_agent, monkeypatch, phase):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'QQ', 'bot', 'credentials', 1)"
        )
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        body = rule("Mapped", "ag_012345678901234567890123456789ab", ("channel", "private", "*"))
        if phase == "wake":
            body.wake_agent_id = "ag_abcdefabcdefabcdefabcdefabcdefab"
        body.sender_identities = SenderIdentities(default_principal_id="old")
        ceiling = BUILT_IN_ROLES["builder"]
        route = await store.save_route("workspace", "route", body, "editor", True, execution_verbs={"old": ceiling})
        await store.receive(incoming("pending"), "credentials")
        worker = Deliveries(store, SimpleNamespace(storage=None), AsyncMock())
        monkeypatch.setattr(worker, "actor", AsyncMock(return_value=object()))
        accept_input = AsyncMock(side_effect=ServiceError("unavailable", "Retry"))
        monkeypatch.setattr(delivery, "accept_input", accept_input)
        if phase == "retry":
            (job,) = await store.query("SELECT * FROM @channel_deliveries")
            await worker.advance(job, account, [route])
            accept_input.assert_awaited_once()
            accept_input.reset_mock()

        ready, proceed = asyncio.Event(), asyncio.Event()
        submit_current = worker.submit_current

        async def before_acceptance(*args, **kwargs):
            ready.set()
            await proceed.wait()
            await submit_current(*args, **kwargs)

        monkeypatch.setattr(worker, "submit_current", before_acceptance)
        (job,) = await store.query("SELECT * FROM @channel_deliveries")
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            tasks.create_task(worker.advance(job, account, [route]))
            await ready.wait()
            body.sender_identities = SenderIdentities(default_principal_id="new")
            await store.save_route("workspace", "route", body, "editor", False, execution_verbs={"new": ceiling})
            proceed.set()
        accept_input.assert_not_awaited()
        assert (await store.query("SELECT status FROM @channel_deliveries"))[0]["status"] == "stopped"

    asyncio.run(exercise())


def test_rebind_waits_for_service_acceptance_and_receipt_commit(channel_storage, published_agent, monkeypatch):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'QQ', 'bot', 'credentials', 1)"
        )
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        body = rule("Mapped", "ag_012345678901234567890123456789ab", ("channel", "private", "*"))
        body.sender_identities = SenderIdentities(default_principal_id="old")
        ceiling = BUILT_IN_ROLES["builder"]
        route = await store.save_route("workspace", "route", body, "editor", True, execution_verbs={"old": ceiling})
        await store.receive(incoming("pending"), "credentials")
        worker = Deliveries(store, SimpleNamespace(access=None, storage=channel_storage), AsyncMock())
        entered, release, editing = asyncio.Event(), asyncio.Event(), asyncio.Event()
        scope = WorkspaceScope("org", "workspace")

        async def principal_for(_session, _access, principal_id, *, confinement, share=False):
            assert principal_id == "old" and confinement == scope
            return Principal(principal_id, "user", (Grant("org", None, BUILT_IN_ROLES["admin"]),), confinement)

        async def accept_input(session, _runtime, actor, _workspace, _body, *, request_key, thread_id):
            assert session.in_transaction() and thread_id is None
            assert actor.id == "old" and allowed_verbs(actor, scope) == ceiling
            entered.set()
            await release.wait()
            return SimpleNamespace(thread=SimpleNamespace(id="accepted"), entry=SimpleNamespace(id=request_key))

        async def rebind():
            editing.set()
            body.sender_identities = SenderIdentities(default_principal_id="new")
            return await store.save_route("workspace", "route", body, "editor", False, execution_verbs={"new": ceiling})

        monkeypatch.setattr(delivery, "principal_for", principal_for)
        monkeypatch.setattr(delivery, "accept_input", accept_input)
        (job,) = await store.query("SELECT * FROM @channel_deliveries")
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            tasks.create_task(worker.advance(job, account, [route]))
            await entered.wait()
            edit = tasks.create_task(rebind())
            await editing.wait()
            (locked,) = await store.query(
                "SELECT pg_try_advisory_xact_lock(hashtextextended('workspace', 60413)) AS acquired"
            )
            assert not locked["acquired"] and not edit.done()
            release.set()
        assert edit.result().binding_id != route.binding_id
        (finished,) = await store.query("SELECT status, thread_id, entry_id, tool_key FROM @channel_deliveries")
        assert finished["status"] == "stopped" and finished["thread_id"] == "accepted"
        assert finished["entry_id"] == finished["tool_key"]

    asyncio.run(exercise())


def test_steering_uses_resolved_identity_and_authority_under_thread_lock(monkeypatch):
    async def exercise():
        scope = WorkspaceScope("org", "workspace")
        route = Route(
            **rule("Mapped", "ag_012345678901234567890123456789ab", ("channel", "group", "*")).model_dump(
                exclude={"sender_identities"}
            ),
            id="route",
            binding_id="binding",
            principal_id=None,
            sender_identities=SenderIdentities(
                default_principal_id="owner",
                senders={"channel": {"one": "owner", "two": "owner", "guest": "runner"}},
            ),
        )
        thread = SimpleNamespace(
            id="thread", session_id="session", current_run_id=None, purpose="chat", archived_at=None
        )
        session = SimpleNamespace(get_one=AsyncMock())
        lock = AsyncMock(return_value=thread)
        monkeypatch.setattr(delivery, "get_thread", lock)
        monkeypatch.setattr(delivery, "workspace_scope", AsyncMock(return_value=scope))
        monkeypatch.setattr(delivery, "find_request", AsyncMock(return_value=None))
        monkeypatch.setattr(delivery, "record", lambda *args, **kwargs: None)
        monkeypatch.setattr(delivery, "accept", AsyncMock())
        monkeypatch.setattr(delivery.submit, "receipt", AsyncMock())
        prepare = AsyncMock(return_value=SimpleNamespace(entry=SimpleNamespace(id="entry")))
        monkeypatch.setattr(delivery.submit, "prepare_message", prepare)

        async def send(sender, role="builder", binding="binding"):
            principal = route.execution_principal("channel", "group", sender)
            actor = Principal(principal, "user", (Grant("org", "workspace", BUILT_IN_ROLES[role]),), scope)
            body = Message.model_validate(
                {
                    "agent_id": route.agent_id,
                    delivery.MESSAGE_INPUT_FIELD: {"content": [{"type": "text", "text": sender}]},
                    "options": {"labels": {"channels.binding": binding}},
                    "delivery": "next_run",
                }
            )
            await delivery.accept_input(
                session, None, actor, "workspace", body, request_key=sender, thread_id=thread.id
            )
            lock.assert_called_with(session, "workspace", thread.id, lock="acceptance")
            return prepare.call_args.args[5]

        first = await send("one")
        assert first.delivery == "next_run"
        thread.current_run_id = "run"
        current = SimpleNamespace(
            id="run",
            principal_id="owner",
            authority=prepare.call_args.kwargs["authority"].model_dump(mode="json"),
            agent_id=route.agent_id,
            agent_revision_id="revision",
            options=first.options.model_dump(mode="json"),
            options_digest=first.options.digest(),
        )
        session.get_one.return_value = current
        for sender in ("one", "two", "unlisted", "other"):
            assert (await send(sender)).delivery == "steer"
        for queued in (await send("guest"), await send("one", "runner"), await send("one", binding="changed")):
            assert queued.delivery == "next_run"
            assert queued.options.digest() != current.options_digest
        # A Run from outside the route may reuse the same options.
        current.principal_id = "other"
        assert (await send("two")).delivery == "next_run"

    asyncio.run(exercise())


def test_native_acceptance_replays_same_request_with_capped_authority(monkeypatch):
    async def exercise():
        scope = WorkspaceScope("org", "workspace")
        verbs = BUILT_IN_ROLES["builder"]
        actor = Principal("owner", "user", (Grant("org", "workspace", verbs),), scope)
        thread = SimpleNamespace(id="thread", session_id="session")
        entry = SimpleNamespace(id="entry", app_id=None, thread_id=thread.id)
        session = SimpleNamespace(get_one=AsyncMock(return_value=thread))
        lookup = AsyncMock(return_value=None)

        async def prepare_thread(_session, _runtime, _actor, _scope, _body, *, request, authority):
            assert authority.principal_id == actor.id and authority.verbs == verbs
            entry.request_kind = request.kind
            entry.request_target = request.target
            entry.request_digest = request.digest
            return thread, SimpleNamespace(entry=entry)

        accept = AsyncMock()
        receipt = SimpleNamespace(entry=entry, thread=thread)
        monkeypatch.setattr(delivery, "workspace_scope", AsyncMock(return_value=scope))
        monkeypatch.setattr(delivery, "find_request", lookup)
        monkeypatch.setattr(delivery, "accept", accept)
        monkeypatch.setattr(delivery, "record", lambda *args, **kwargs: None)
        monkeypatch.setattr(delivery.submit, "prepare_thread", prepare_thread)
        monkeypatch.setattr(delivery.submit, "receipt", AsyncMock(return_value=receipt))
        body = NewThread.model_validate(
            {
                "agent_id": "ag_012345678901234567890123456789ab",
                delivery.MESSAGE_INPUT_FIELD: {"content": [{"type": "text", "text": "message"}]},
                "delivery": "next_run",
            }
        )

        async def submit(body):
            return await delivery.accept_input(
                session, None, actor, scope.workspace_id, body, request_key="channels-existing", thread_id=None
            )

        assert await submit(body) == receipt
        lookup.return_value = entry
        assert await submit(body) == receipt
        accept.assert_awaited_once()
        with pytest.raises(ServiceError) as rejected:
            await submit(body.model_copy(update={"delivery": "steer"}))
        assert rejected.value.code == "conflict"

    asyncio.run(exercise())


def test_service_write_rolls_back_if_channel_receipt_cannot_commit(channel_storage, published_agent, monkeypatch):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'QQ', 'bot', 'credentials', 1)"
        )
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        body = rule("Mapped", "ag_012345678901234567890123456789ab", ("channel", "private", "*"))
        body.sender_identities = SenderIdentities(default_principal_id="owner")
        route = await store.save_route(
            "workspace", "route", body, "editor", True, execution_verbs={"owner": BUILT_IN_ROLES["runner"]}
        )
        await store.receive(incoming("pending"), "credentials")
        worker = Deliveries(store, SimpleNamespace(storage=None), AsyncMock())
        monkeypatch.setattr(worker, "actor", AsyncMock(return_value=object()))

        async def accepted(session, *_args, **_kwargs):
            await QuerySession(session).execute(
                "INSERT INTO organizations (id, name) VALUES ('accept-marker', 'Accepted')"
            )
            return SimpleNamespace(thread=SimpleNamespace(id="thread"), entry=SimpleNamespace(id="entry"))

        monkeypatch.setattr(delivery, "accept_input", accepted)
        monkeypatch.setattr(worker, "save_receipt", AsyncMock(side_effect=RuntimeError("Receipt write failed")))
        (job,) = await store.query("SELECT * FROM @channel_deliveries")
        with pytest.raises(RuntimeError, match="Receipt write failed"):
            await worker.advance(job, account, [route])
        assert not await store.query("SELECT id FROM organizations WHERE id = 'accept-marker'")
        (pending,) = await store.query("SELECT status, tool_key, tool_request FROM @channel_deliveries")
        assert pending["status"] == "queued" and pending["tool_key"] and pending["tool_request"]

    asyncio.run(exercise())

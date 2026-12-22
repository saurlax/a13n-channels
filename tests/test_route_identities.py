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
from a13n_service.tenancy.access import Access
from a13n_service.tenancy.authorize import BUILT_IN_ROLES, Grant, Principal, WorkspaceScope, allowed_verbs
from fastapi import FastAPI
from test_delivery_routes import incoming, prompt_name, rule, store_for

from a13n_channels import app, delivery, replies
from a13n_channels.delivery import Deliveries
from a13n_channels.replies import Replies, reply_generation
from a13n_channels.routing import SenderIdentities, Source, select_route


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
        monkeypatch.setattr(worker, "actor", AsyncMock(side_effect=lambda principal, account, ceiling: principal))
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

        monkeypatch.setattr(delivery.submit, "create_thread", create)
        monkeypatch.setattr(delivery.submit, "submit_message", append)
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

import asyncio
import hmac
import json
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
from a13n_harness.plugin_factories import build_harness_plugin_factory_catalog
from a13n_service.distribution import OSS
from a13n_service.infra.http import install_error_envelope
from a13n_service.migrations import apps
from a13n_service.settings import Database
from a13n_service.tenancy.authorize import Grant, Principal
from alembic import command
from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import text
from test_delivery_routes import store_for
from test_github import AUTHOR, CURSOR

from a13n_channels import app, tools
from a13n_channels.channels.github import GitHubConnection
from a13n_channels.database import database
from a13n_channels.routing import RouteInput, Source


def test_github_app_webhook(channel_storage, monkeypatch):
    org, workspace = "org_1123456789abcdef0123", "ws_1123456789abcdef0123"
    store = store_for(channel_storage)
    definition = app.definition()
    actor = Principal("owner", "user", (Grant(org, None, frozenset({"read", "write", "run"})),))
    runtime = SimpleNamespace(
        storage=channel_storage,
        keys=store.keys,
        plugins=build_harness_plugin_factory_catalog(plugin_keys=(app.APP_ID, "saurlax.channels.delivery")),
        access=SimpleNamespace(
            authenticator=SimpleNamespace(authenticate=AsyncMock(return_value=SimpleNamespace(principal=actor)))
        ),
        apps=SimpleNamespace(require=lambda app_id: app_id),
        redis=SimpleNamespace(eval=AsyncMock(return_value=(1, 60))),
    )
    api = FastAPI()
    api.state.runtime = runtime
    api.include_router(definition.routers[0])
    api.include_router(definition.webhook_routers[0])
    install_error_envelope(api)
    repo = {"id": 1, "full_name": "owner/repo"}

    async def request(self, method, path, **kwargs):
        if path == "/app":
            return {"id": 12, "slug": "channel"}
        if path == "/app/installations/34/access_tokens":
            return {"token": "installation-token", "expires_at": "2099-01-01T00:00:00Z"}
        if path == "/user":
            return {"login": "classic", "id": 42}
        if path == "/notifications":
            return []
        assert await self.token() == "installation-token"
        if path == "/repos/owner/repo":
            return repo
        assert path == "/repos/owner/repo/issues/42/comments" and method == "POST"
        return {"id": 123}

    monkeypatch.setattr(GitHubConnection, "request", request)
    monkeypatch.setattr(GitHubConnection, "app_jwt", lambda self: "jwt")

    async def exercise():
        await store.query(
            "INSERT INTO organizations (id, name, settings) VALUES (?, 'GitHub', CAST(? AS jsonb))",
            org,
            json.dumps({"app_plugins": {"enabled": [app.APP_ID]}}),
        )
        await store.query("INSERT INTO workspaces (id, organization_id, name) VALUES (?, ?, 'GitHub')", workspace, org)
        async with AsyncExitStack() as stack:
            await definition.startup(runtime, stack)
            active = runtime.plugins.require(app.APP_ID).channels
            client = await stack.enter_async_context(
                httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://service")
            )
            prefix = "/api/v1/apps/saurlax.channels"
            headers = {"X-Workspace-ID": workspace}
            accounts = prefix + "/github_app/accounts"
            body = {
                "name": "GitHub",
                "app_id": "12",
                "installation_id": "34",
                "private_key": "test-private",
                "webhook_secret": "test-secret",
            }
            missing = {k: v for k, v in body.items() if k != "webhook_secret"}
            invalid = await client.post(accounts, headers=headers, json=missing)
            assert invalid.status_code == 400 and "test-private" not in invalid.text
            response = await client.post(accounts, headers=headers, json=body)
            assert response.status_code == 201, response.text
            assert response.json()["state"] == "webhook"
            assert "test-private" not in response.text and "test-secret" not in response.text
            channel = response.json()["id"]
            path = f"/api/v1/app-webhooks/saurlax.channels/github-app/{channel}"
            edit = accounts + "/" + channel
            assert channel in await active._enabled_accounts()
            assert channel not in await active._listener_accounts()
            (original,) = await store.query("SELECT * FROM @github_accounts")
            assert "test-secret" not in original["webhook_secret"] and "test-private" not in original["credentials"]
            await store.query("UPDATE @github_accounts SET webhook_secret = NULL")
            result = await client.get(prefix + "/accounts", headers=headers)
            assert result.json()["accounts"][0]["state"] == "webhook_required"

            async def post(event, payload, secret="test-secret", url=path):
                data = payload if isinstance(payload, bytes) else json.dumps(payload, indent=2).encode()
                signed = {"X-GitHub-Event": event}
                if secret:
                    signed["X-Hub-Signature-256"] = "sha256=" + hmac.digest(secret.encode(), data, "sha256").hex()
                return (await client.post(url, headers=signed, content=data)).status_code

            assert await post("ping", {}) == 404
            assert (await client.patch(edit, headers=headers, json={"webhook_secret": "new-secret"})).status_code == 200
            assert await post("ping", {}) == 401
            assert await post("ping", {}, "new-secret") == 204
            (updated,) = await store.query("SELECT * FROM @github_accounts")
            assert store.github_credentials(updated).private_key.get_secret_value() == "test-private"
            with monkeypatch.context() as patch:
                bind = AsyncMock(side_effect=AssertionError("Identity changes must be rejected locally"))
                patch.setattr(GitHubConnection, "bind", bind)
                for change in ({"installation_id": "35"}, {"app_id": "13"}):
                    assert (await client.patch(edit, headers=headers, json=change)).status_code == 400
                bind.assert_not_awaited()
            assert (
                await client.patch(edit, headers=headers, json={"webhook_secret": "test-secret"})
            ).status_code == 200
            assert (await client.patch(edit, headers=headers, json={"private_key": "replacement"})).status_code == 200
            (account,) = await store.query("SELECT * FROM @github_accounts")
            assert store.github_credentials(account).private_key.get_secret_value() == "replacement"
            assert await post("ping", {}) == 204
            assert await post("ping", {}, url=path + "missing") == 404
            assert await post("ping", b"{", None) == 401
            assert await post("ping", b"{", "invalid") == 401
            assert await post("ping", b"{") == 400

            async def unread():
                raise AssertionError("Rejected headers must not consume the body")
                yield b""

            bad_signature = {"X-Hub-Signature-256": "sha1=invalid"}
            assert (await client.post(path, content=unread(), headers=bad_signature)).status_code == 401
            signed = {"X-Hub-Signature-256": "sha256=" + "0" * 64}
            oversized = await client.post(path, content=unread(), headers={**signed, "Content-Length": "2097153"})
            assert oversized.status_code == 413 and oversized.headers["Connection"] == "close"

            async def chunks():
                yield b"x" * (2 * 1024 * 1024)
                yield b"x"

            oversized = await client.post(path, content=chunks(), headers=signed)
            assert oversized.status_code == 413 and oversized.headers["Connection"] == "close"
            assert await post("issues", {"action": "opened", "installation": {"id": 34}}) == 400
            for event in ("ping", "push", "issues"):
                for installation in (None, [], {}, {"id": True}, {"id": "34"}, {"id": 34.0}, {"id": 99}):
                    assert await post(event, {"installation": installation}) == 403

            route = RouteInput(
                name="GitHub",
                agent_id="agent",
                wake_agent_id="wake",
                multiparty_messages="mentions",
                sources=[Source(channel_id=channel, kind="*", conversation_id="*", repository="Owner/Repo")],
                allowed_users={channel: ["Caller"]},
            )
            await store.save_route(workspace, "github", route, "owner", True)
            issue = {
                "id": 2,
                "number": 42,
                "title": "Title",
                "body": "@channel hello",
                "user": AUTHOR,
                "created_at": CURSOR,
                "updated_at": CURSOR,
            }
            payload = {
                "repository": repo,
                "installation": {"id": 34},
                "sender": AUTHOR,
                "issue": issue,
                "action": "opened",
            }
            unbound = {key: value for key, value in payload.items() if key != "installation"}
            for event in (
                "issues",
                "issue_comment",
                "pull_request",
                "pull_request_review",
                "pull_request_review_comment",
            ):
                assert await post(event, unbound) == 403
            assert await post("issues", dict(payload, issue=dict(issue, id="bad"))) == 400
            assert sorted(await asyncio.gather(post("issues", payload), post("issues", payload))) == [202, 204]
            assert await post("push", {}) == 204
            assert await post("issues", dict(payload, action="edited")) == 204
            for login, kind in [("other", "Bot"), ("channel[bot]", "User")]:
                assert (
                    await post(
                        "issues", dict(payload, issue=dict(issue, id=3, user=dict(AUTHOR, login=login, type=kind)))
                    )
                    == 204
                )
            assert await post("issues", dict(payload, repository=dict(repo, id=5, full_name="owner/other"))) == 204
            assert len(await store.query("SELECT * FROM @channel_messages")) == 1
            await post("issues", dict(payload, issue=dict(issue, id=4, user=dict(AUTHOR, login="unknown"))))
            await post("issues", dict(payload, issue=dict(issue, id=5, body="no mention")))
            assert len(await store.query("SELECT * FROM @channel_deliveries")) == 1
            pull = dict(payload, pull_request=dict(issue, id=6), issue=dict(issue, pull_request={}))
            assert (
                await post("pull_request", dict(pull, action="review_requested", requested_reviewer={"login": "other"}))
                == 204
            )
            assert (
                await post("pull_request", dict(pull, action="review_requested", requested_team={"slug": "channel"}))
                == 204
            )
            for invalid_body in ([], {}, False, 0):
                assert await post("issues", dict(payload, issue=dict(issue, body=invalid_body))) == 400
                review = dict(issue, body=invalid_body, state="approved")
                assert await post("pull_request_review", dict(pull, action="submitted", review=review)) == 400
            for event, action, fields in [
                ("issue_comment", "created", {"comment": issue}),
                ("pull_request", "opened", {}),
                ("pull_request", "ready_for_review", {}),
                ("pull_request_review", "submitted", {"review": dict(issue, submitted_at=CURSOR)}),
                ("pull_request_review_comment", "created", {"comment": issue}),
                ("pull_request", "review_requested", {"requested_reviewer": {"login": "Channel[bot]"}}),
            ]:
                assert await post(event, dict(pull, action=action, **fields)) == 202
            jobs = await store.query("SELECT * FROM @channel_deliveries")
            assert len(jobs) == 7 and sum(job["kind"] == "pull_request" for job in jobs) == 6
            assert all(job["status"] == "wake_queued" and job["conversation_id"] == "owner/repo#42" for job in jobs)
            await check_routed_tools(active, actor, channel, org, workspace, monkeypatch)
            classic = prefix + "/github/accounts"
            pat = {"name": "Classic", "token": "ghp_test"}
            invalid_pat = {**pat, "webhook_secret": "test-secret"}
            assert (await client.post(classic, headers=headers, json=invalid_pat)).status_code == 400
            created = await client.post(classic, headers=headers, json=pat)
            assert created.status_code == 201
            classic_id = created.json()["id"]
            assert (await client.patch(f"{classic}/{classic_id}", headers=headers, json=invalid_pat)).status_code == 400
            assert await post("ping", {}, url=path.replace(channel, classic_id)) == 404
            assert set(await active._listener_accounts()) == {classic_id}
            assert set(await active._enabled_accounts()) == {classic_id, channel}
            await store.query("UPDATE workspaces SET archived_at=now() WHERE id=?", workspace)
            assert await post("ping", {}) == 404
            await store.query("UPDATE workspaces SET archived_at=NULL WHERE id=?", workspace)
            await store.query("UPDATE organizations SET settings='{}' WHERE id=?", org)
            assert await post("ping", {}) == 404
        await channel_storage.close()

    asyncio.run(exercise())


async def check_routed_tools(active, actor, channel, org, workspace, monkeypatch):
    # Simulate Service assigning the wake-approved issue to the target Run.
    await active.store.query(
        """UPDATE @channel_deliveries SET status='submitted', tool_key='channels-issue'
           WHERE channel_id=? AND message_id='1:opened:2'""",
        channel,
    )
    run = SimpleNamespace(
        id="run",
        status="running",
        current_attempt_id="attempt",
        trigger="input",
        source_entry_id="entry",
        workspace_id=workspace,
        principal_id="owner",
        agent_id="agent",
        authority={
            "principal_id": "owner",
            "organization_id": org,
            "workspace_id": workspace,
            "verbs": ["read", "run"],
        },
    )

    @asynccontextmanager
    async def run_session(_storage):
        yield SimpleNamespace(get=AsyncMock(return_value=run), scalars=AsyncMock(return_value=["channels-issue"]))

    instance = SimpleNamespace(
        identity=SimpleNamespace(issuer="a13n-service", subject="owner"),
        agent_instance_id="run",
        host_refs={"run_id": "run", "attempt_id": "attempt"},
    )
    ctx = SimpleNamespace(tool_call_id="reply", deps=SimpleNamespace(instance=instance))
    plugin = tools.ChannelTools("channels", active.host.plugins.require(app.DELIVERY_FACTORY_KEY))
    with monkeypatch.context() as patch:
        patch.setattr(tools, "short_session", run_session)
        patch.setattr(active.deliveries, "actor", AsyncMock(return_value=actor))
        _, account, job = await plugin.source(ctx)
        assert account["id"] == channel and account["platform"] == "github_app"
        assert job["message_id"] == "1:opened:2"
        assert job["message_id"] in {item["id"] for item in await plugin.channel_list_messages(ctx)}
        assert (await plugin.channel_get_message(ctx))["id"] == job["message_id"]
        assert await plugin.channel_send_message(ctx, "reply") == {"status": "sent", "message_id": "123"}


def test_github_webhook_upgrade_preserves_accounts(channels_database_url, channel_storage):
    settings = Database(url=SecretStr(channels_database_url))
    table = database.name("github_accounts")
    with apps.migration_connection(settings, OSS, database) as config:
        connection = config.attributes["connection"]
        command.downgrade(config, "a84e2d719f56")
        try:
            for platform in ("github", "github_app"):
                connection.execute(
                    text(f"INSERT INTO {table} VALUES (:id, 'org', 'ws', 'GitHub', :id, 'bot', 'encrypted', 'cursor')"),
                    {"id": platform},
                )
            connection.commit()
        finally:
            command.upgrade(config, "head")
        assert connection.execute(
            text(f"SELECT platform, credentials, cursor, webhook_secret FROM {table} ORDER BY platform")
        ).all() == [("github", "encrypted", "cursor", None), ("github_app", "encrypted", "cursor", None)]

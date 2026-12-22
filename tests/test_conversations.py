import asyncio
import hashlib
import json
import sqlite3
from contextlib import AsyncExitStack, closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from a13n_harness.plugin_factories import build_harness_plugin_factory_catalog
from a13n_service.distribution import OSS
from a13n_service.infra.http import install_error_envelope
from a13n_service.infra.tasks import Tasks
from a13n_service.migrations import apps
from a13n_service.settings import Database
from a13n_service.tenancy.authorize import Grant, Principal
from alembic import command
from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import text
from test_delivery_routes import incoming, rule, store_for

from a13n_channels import accounts as accounts_module
from a13n_channels import app
from a13n_channels.channels.qq import QQCreate
from a13n_channels.database import database
from a13n_channels.import_sqlite import UNCHANGED_TABLES, import_sqlite
from a13n_channels.legacy_history import LEGACY_PLATFORMS, legacy_message_columns
from a13n_channels.messages import ChannelAttachment, ChannelMessage, parse_timestamp
from a13n_channels.replies import Replies


def test_conversations_http_aggregates_current_accounts_and_paginates(channel_storage, monkeypatch):
    org = "org_0123456789abcdef0123"
    workspace = "ws_0123456789abcdef0123"
    other = "ws_0123456789abcdef0124"
    prefix = "/api/v1/apps/saurlax.channels/conversations"

    async def exercise():
        store = store_for(channel_storage)
        actor = Principal("reader", "user", (Grant(org, None, frozenset({"read"})),))
        runtime = SimpleNamespace(
            storage=channel_storage,
            keys=store.keys,
            tasks=Tasks(),
            plugins=build_harness_plugin_factory_catalog(plugin_keys=(app.APP_ID, "saurlax.channels.delivery")),
            access=SimpleNamespace(
                authenticator=SimpleNamespace(authenticate=AsyncMock(return_value=SimpleNamespace(principal=actor)))
            ),
            apps=SimpleNamespace(require=lambda app_id: app_id),
        )
        await store.query(
            "INSERT INTO organizations (id, name, settings) VALUES (?, 'Org', CAST(? AS jsonb))",
            org,
            json.dumps({"app_plugins": {"enabled": [app.APP_ID]}}),
        )
        for ws in (workspace, other):
            await store.query("INSERT INTO workspaces (id, organization_id, name) VALUES (?, ?, 'Workspace')", ws, org)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('qq', ?, ?, 'Support', 'qq-current', 'secret', 1)", org, workspace
        )
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('foreign', ?, ?, 'Foreign', 'qq-foreign', 'secret', 1)", org, other
        )
        await store.query(
            "INSERT INTO @weixin_accounts VALUES ('wx', ?, ?, 'Weixin', 'wx-bot', 'secret', '')", org, workspace
        )
        await store.query(
            "INSERT INTO @weixin_accounts VALUES ('unpaired', ?, ?, 'Pending', NULL, NULL, '')", org, workspace
        )
        await store.query(
            "INSERT INTO @github_accounts VALUES ('gh', ?, ?, 'GitHub', 'github_app', 'gh-bot', 'secret', '')",
            org,
            workspace,
        )
        await store.query(
            "INSERT INTO @connector_accounts VALUES ('mq', ?, ?, 'Events', 'mqtt', 'mq-bot', 'secret', '')",
            org,
            workspace,
        )

        async def insert(channel, account, message_id, kind, conversation, timestamp, structured=None):
            message = ChannelMessage(
                id=message_id,
                channel_id=channel,
                kind=kind,
                conversation_id=conversation,
                sender_id="sender",
                text="x" * 550 if message_id == "topic" else message_id,
                timestamp=timestamp,
                bot_mentioned=True,
                attachments=(ChannelAttachment(kind="image", media_type="image/png", filename="photo.png"),),
                structured=structured or {},
            )
            async with store.transaction() as db:
                return await store._receive_message(
                    db,
                    {"id": channel, "app_id": account, "workspace_id": other if channel == "foreign" else workspace},
                    message,
                    "hidden-context" if channel == "qq" else None,
                )

        (account,) = await store.query("SELECT * FROM @channel_accounts WHERE id = 'qq'")
        clock = parse_timestamp("2026-01-01T06:00:00Z")
        monkeypatch.setattr(accounts_module, "datetime", SimpleNamespace(now=lambda _: clock))
        assert await insert(
            "qq",
            "qq-current",
            "source",
            "private",
            "friend",
            "2026-01-01T06:00:00Z",
            {"title": "Friend", "nested": {"qq_context": "hidden-context"}},
        )
        assert not await insert(
            "qq", "qq-current", "source", "private", "friend", "2026-01-01T23:00:00Z", {"title": "Duplicate"}
        )
        await store.record_outbound(account, "private", "friend", "old reply", "ack-old", reply_to_message_id="source")
        await insert("qq", "qq-current", "latest", "private", "friend", "2026-01-01T15:00:00+08:00")
        await insert("qq", "qq-old", "old-bot", "private", "friend", "2026-01-01T09:00:00Z")
        await insert("foreign", "qq-foreign", "foreign", "private", "friend", "2026-01-01T10:00:00Z")
        await insert("wx", "wx-bot", "private", "private", "wx-peer", "2026-01-01T04:00:00Z")
        await insert(
            "gh",
            "gh-bot",
            "issue",
            "issue",
            "owner/repo#1",
            "2026-01-01T08:00:00Z",
            {"conversation_name": "A GitHub issue"},
        )
        await insert("mq", "mq-bot", "topic", "topic", "a/b/c", "2026-01-01T08:05:00Z")
        await store.query(
            """INSERT INTO @channel_deliveries
               (id, workspace_id, route_id, binding_id, agent_id, channel_id, account_id, kind,
                conversation_id, message_id, destination)
               VALUES ('delivery', ?, 'route', 'binding', 'agent', 'qq', 'qq-current', 'private',
                       'friend', 'latest', 'destination')""",
            workspace,
        )
        for call, status, body in (("call", "sending", "ledger text"), ("legacy", "sent", "ledger only")):
            await store.query(
                "INSERT INTO @channel_sends (delivery_id, call_id, text, status) VALUES ('delivery', ?, ?, ?)",
                call,
                body,
                status,
            )
        clock = parse_timestamp("2026-01-01T07:00:00Z")
        await store.finish_send(account, "delivery", "call", "sent", "acknowledged", "new reply")
        await store.finish_send(account, "delivery", "call", "sent", "acknowledged", "new reply")
        clock = parse_timestamp("2026-01-01T08:30:00Z")
        await store.record_outbound(account, "group", "proactive-only", "hello", "proactive")
        await store.record_outbound(account, "group", "proactive-only", "another", "proactive-2")
        stored = await store.source_message(account, "source")
        assert stored.structured == {"title": "Friend", "nested": {}}

        definition = app.definition()
        api = FastAPI()
        api.state.runtime = runtime
        api.include_router(definition.routers[0])
        install_error_envelope(api)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://service") as client:
            headers = {"X-Workspace-ID": workspace}
            assert (await client.get(prefix, headers=headers)).json() == {
                "configured": False,
                "conversations": [],
                "has_more": False,
                "next_cursor": None,
            }
            async with AsyncExitStack() as stack:
                await definition.startup(runtime, stack)
                response = await client.get(prefix, headers=headers)
                assert response.status_code == 200
                summaries = response.json()["conversations"]
                assert [(item["platform"], item["conversation_id"]) for item in summaries] == [
                    ("qq", "proactive-only"),
                    ("mqtt", "a/b/c"),
                    ("github_app", "owner/repo#1"),
                    ("qq", "friend"),
                    ("weixin", "wx-peer"),
                ]
                assert len(summaries[1]["latest_message"]["text"]) == 500
                assert summaries[2]["conversation_name"] == "A GitHub issue"
                assert summaries[3]["conversation_name"] == "Friend"
                assert summaries[3]["account_id"] == "qq-current"
                assert summaries[3]["latest_message"]["direction"] == "outgoing"
                assert summaries[3]["latest_message"]["text"] == "new reply"
                assert (
                    len((await client.get(prefix, headers=headers, params={"limit": 2})).json()["conversations"]) == 2
                )
                other_list = await client.get(prefix, headers={"X-Workspace-ID": other})
                assert [item["channel_id"] for item in other_list.json()["conversations"]] == ["foreign"]
                assert other_list.json()["conversations"][0]["latest_message"]["text"] == "foreign"

                path = prefix + "/messages"
                selection = {"channel_id": "qq", "kind": "private", "conversation_id": "friend", "limit": 2}
                response = await client.get(path, headers=headers, params=selection)
                assert response.status_code == 200
                page = response.json()
                assert page["conversation"]["account_id"] == "qq-current"
                assert [(row["direction"], row["text"], row["timestamp"]) for row in page["messages"]] == [
                    ("incoming", "latest", "2026-01-01T07:00:00Z"),
                    ("outgoing", "new reply", "2026-01-01T07:00:00Z"),
                ]
                assert page["messages"][0]["bot_mentioned"] is True
                assert page["messages"][0]["attachments"][0]["filename"] == "photo.png"
                assert page["messages"][1]["reply_to_message_id"] == "latest"
                assert page["has_more"] and int(page["next_before"]) > 0
                assert "qq_context" not in response.text and "hidden-context" not in response.text
                earlier = (
                    await client.get(
                        path,
                        headers=headers,
                        params={
                            **selection,
                            "before": page["next_before"],
                            "account_id": "qq-current",
                        },
                    )
                ).json()
                assert [(row["direction"], row["text"], row["timestamp"]) for row in earlier["messages"]] == [
                    ("incoming", "source", "2026-01-01T06:00:00Z"),
                    ("outgoing", "old reply", "2026-01-01T06:00:00Z"),
                ]
                assert not earlier["has_more"] and earlier["next_before"] is None
                for channel_id, kind, conversation_id in (("gh", "issue", "owner/repo#1"), ("mq", "topic", "a/b/c")):
                    result = (
                        await client.get(
                            path,
                            headers=headers,
                            params={
                                "channel_id": channel_id,
                                "kind": kind,
                                "conversation_id": conversation_id,
                            },
                        )
                    ).json()
                    assert result["conversation"]["conversation_id"] == conversation_id
                    assert len(result["messages"]) == 1
                assert (await client.get(path, headers={"X-Workspace-ID": other}, params=selection)).status_code == 404
                assert (
                    await client.get(path, headers=headers, params={**selection, "channel_id": "missing"})
                ).status_code == 404
                assert (
                    await client.get(path, headers=headers, params={**selection, "before": "broken"})
                ).status_code == 400
                assert (await client.get(path, headers=headers, params={**selection, "limit": 201})).status_code == 400
                await insert(
                    "qq",
                    "qq-current",
                    "late",
                    "private",
                    "friend",
                    "2026-01-01T05:00:00Z",
                    {"conversation_name": "Renamed friend"},
                )
                summary = (await client.get(prefix, headers=headers)).json()["conversations"][3]
                assert summary["conversation_name"] == "Renamed friend"
                assert summary["latest_message"]["text"] == "new reply"
                tail = (await client.get(path, headers=headers, params={**selection, "limit": 1})).json()
                assert tail["messages"][0]["message_id"] == "late"

                await store.query("UPDATE @qq_accounts SET app_id = 'qq-old' WHERE id = 'qq'")
                stale = await client.get(
                    path,
                    headers=headers,
                    params={
                        **selection,
                        "before": page["next_before"],
                        "account_id": "qq-current",
                    },
                )
                assert stale.status_code == 404
                rebound = (await client.get(path, headers=headers, params=selection)).json()
                assert rebound["conversation"]["account_id"] == "qq-old"
                assert [message["message_id"] for message in rebound["messages"]] == ["old-bot"]
                unpaired = (
                    await client.get(path, headers=headers, params={**selection, "channel_id": "unpaired"})
                ).json()
                assert unpaired["conversation"]["account_id"] is None
                assert unpaired["messages"] == []

                for index in range(205):
                    assert await insert(
                        "mq", "mq-bot", f"message-{index}", "topic", f"tied/{index}", "2026-01-02T08:00:00Z"
                    )
                first = (await client.get(prefix, headers=headers, params={"limit": 200})).json()
                assert first["has_more"] and len(first["conversations"]) == 200
                final = (
                    await client.get(prefix, headers=headers, params={"limit": 200, "cursor": first["next_cursor"]})
                ).json()
                assert not final["has_more"] and final["next_cursor"] is None
                seen = [row["conversation_id"] for row in first["conversations"] + final["conversations"]]
                assert seen[:205] == [f"tied/{index}" for index in reversed(range(205))]
                assert len(seen) == len(set(seen)) == 209
                for invalid in (
                    "",
                    "garbage",
                    "2026-02-31T00:00:00.000000Z/1",
                    "2026-01-02T08:00:00.000000Z/0",
                    "2026-01-02T08:00:00.000000Z/9223372036854775808",
                ):
                    response = await client.get(prefix, headers=headers, params={"cursor": invalid})
                    assert response.status_code == 400
                    assert response.json()["error"]["code"] == "invalid_argument"

    asyncio.run(exercise())


def test_concurrent_qq_replies_claim_unique_sequences(channel_storage, monkeypatch):
    async def exercise():
        store = store_for(channel_storage)
        credentials = QQCreate(name="Bot", app_id="10001", app_secret="secret")
        sealed = store.encrypt("org", "channel", credentials)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'Bot', '10001', ?, 1)", sealed
        )
        assert await store.receive(incoming("source"), sealed)
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        sequences = []

        class QQTransport:
            def __init__(self, *_):
                pass

            async def reply(self, message, message_text, sequence):
                assert message.id == "source" and message_text == "Concurrent reply"
                await asyncio.sleep(0)
                sequences.append(sequence)
                return f"sent-{sequence}"

        monkeypatch.setattr(app, "QQConnection", QQTransport)
        async with httpx.AsyncClient() as http:
            runtime = app.ChannelsRuntime(SimpleNamespace(), store, http)
            results = await asyncio.gather(
                *(runtime.send_reply(account, "source", "Concurrent reply") for _ in range(24))
            )
        assert sorted(sequences) == list(range(1, 25))
        assert set(results) == {f"sent-{sequence}" for sequence in range(1, 25)}
        (row,) = await store.query("SELECT reply_sequence FROM @channel_message_contexts")
        assert row["reply_sequence"] == 24

    asyncio.run(exercise())


def test_listener_acknowledgment_records_transcript(channel_storage, monkeypatch):
    async def exercise():
        store = store_for(channel_storage)
        await store.query(
            "INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'Bot', 'bot', 'credentials', 1)"
        )
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        await store.save_route(
            "workspace", "route", rule("Route", "agent", ("channel", "private", "*")), principal_id="owner", create=True
        )
        assert await store.receive(incoming("source"), "credentials")
        (job,) = await store.query("SELECT * FROM @channel_deliveries")
        replies = Replies(store, SimpleNamespace(storage=channel_storage))
        monkeypatch.setattr(replies, "authorize_reply", AsyncMock())
        lease = app.Lease.new("channel")
        assert await store.acquire_listener(lease)
        acknowledged = asyncio.Event()
        ready = asyncio.Event()
        started = asyncio.Event()
        ready.set()

        async def send(message_id, text):
            assert (message_id, text) == ("source", "listener reply")
            started.set()
            await acknowledged.wait()
            return "listener-receipt"

        worker = asyncio.create_task(replies.send_pending(lease, account, ready, send))
        request = asyncio.create_task(replies.request(job, "call", "listener reply", account, "run", "attempt"))
        try:
            async with asyncio.timeout(5):
                await started.wait()
                assert not await store.query("SELECT * FROM @channel_messages WHERE direction = 'outgoing'")
                acknowledged.set()
                assert await request == {"status": "sent", "message_id": "listener-receipt"}
            (row,) = await store.query("SELECT * FROM @channel_messages WHERE direction = 'outgoing'")
            assert (
                row["kind"],
                row["conversation_id"],
                row["reply_to_message_id"],
                row["external_message_id"],
                row["text"],
            ) == (
                "private",
                "user",
                "source",
                "listener-receipt",
                "listener reply",
            )
        finally:
            worker.cancel()
            request.cancel()
            await asyncio.gather(worker, request, return_exceptions=True)

    asyncio.run(exercise())


def seed_legacy_history(execute, name, store, *, include_missing_source=True):
    org = "migration-org"
    workspace = "migration-workspace"
    account_columns = {
        "qq": "id, organization_id, workspace_id, name, app_id, app_secret, intents",
        "weixin": "id, organization_id, workspace_id, name, bot_id, credentials, cursor",
        "github": "id, organization_id, workspace_id, name, app_id, credentials, cursor, platform",
        "connector": "id, organization_id, workspace_id, name, app_id, credentials, cursor, platform",
    }
    envelopes = {}
    for platform, columns in account_columns.items():
        channel_id = f"legacy-{platform}"
        account_id = f"{platform}-bot"
        message_id = f"{platform}-input"
        values = dict(zip(columns.split(", "), (channel_id, org, workspace, "Migration", account_id), strict=False))
        if platform == "qq":
            values.update(app_secret="test", intents=1)
        else:
            values.update(credentials="test", cursor="")
        if platform in {"github", "connector"}:
            values["platform"] = "github" if platform == "github" else "mqtt"
        execute(
            f"INSERT INTO {name(platform + '_accounts')} ({columns}) VALUES ({', '.join(':' + key for key in values)})",
            values,
        )
        payload = ChannelMessage(
            id=message_id,
            channel_id=channel_id,
            kind="private",
            conversation_id="peer",
            sender_id="sender",
            text=f"From {platform}",
            timestamp="2026-01-01T14:00:00+08:00",
            bot_mentioned=True,
            attachments=(ChannelAttachment(kind="image", media_type="image/png", filename="photo.png"),),
            structured={"conversation_name": f"{platform} chat", "nested": {"qq_context": "omit this"}},
        ).model_dump()
        columns = ["channel_id", "account_id", "message_id", "payload"]
        values = {"channel_id": channel_id, "account_id": account_id, "message_id": message_id}
        if platform != "github":
            key = (
                store.qq_message_key(channel_id, account_id, message_id)
                if platform == "qq"
                else f"{channel_id}:{message_id}"
            )
            envelopes[platform] = store.seal(org, f"channels.{platform}_messages", "context", key, b'{"url":"private"}')
        if platform == "qq":
            payload["qq_context"] = envelopes[platform]
            columns.append("reply_sequence")
            values["reply_sequence"] = 7
        elif platform != "github":
            columns.append("context")
            values["context"] = envelopes[platform]
        values["payload"] = json.dumps(payload)
        execute(
            f"INSERT INTO {name(platform + '_messages')} ({', '.join(columns)}) VALUES ({', '.join(':' + key for key in columns)})",
            values,
        )
    legacy_sources = [("delivered", "qq-input")]
    if include_missing_source:
        legacy_sources.append(("missing-source", "missing"))
    for delivery_id, source in legacy_sources:
        execute(
            f"""INSERT INTO {name("channel_deliveries")}
               (id, workspace_id, route_id, binding_id, agent_id, channel_id, account_id, kind, conversation_id,
                message_id, status, next_at, destination)
               VALUES (:id, :workspace, 'route', 'binding', 'agent', 'legacy-qq', 'qq-bot', 'private',
                       :conversation, :source, 'done', 0, 'destination')""",
            {
                "id": delivery_id,
                "workspace": workspace,
                "source": source,
                "conversation": "peer" if delivery_id == "delivered" else "outbound-only",
            },
        )
        execute(
            f"""INSERT INTO {name("channel_sends")} (delivery_id, call_id, text, status, message_id)
                VALUES (:id, 'send', 'Legacy reply', 'sent', 'receipt'),
                       (:id, 'failed', 'Failed send', 'failed', NULL)""",
            {"id": delivery_id},
        )
    return envelopes


LEGACY_DIGEST = hashlib.sha256(b"rich or quoted preview").hexdigest()


def seed_digest_sends(execute, name):
    for platform in ("qq", "github"):
        execute(
            f"""INSERT INTO {name("channel_deliveries")}
               (id, workspace_id, route_id, binding_id, agent_id, channel_id, account_id, kind, conversation_id,
                message_id, status, next_at, destination)
               VALUES (:id, 'migration-workspace', 'route', 'binding', 'agent', :channel_id, :account_id, 'private',
                       'peer', :source, 'done', 0, 'destination')""",
            {
                "id": f"digest-{platform}",
                "channel_id": f"legacy-{platform}",
                "account_id": f"{platform}-bot",
                "source": f"{platform}-input",
            },
        )
        execute(
            f"""INSERT INTO {name("channel_sends")} (delivery_id, call_id, text, status, message_id)
                VALUES (:id, 'digest', :digest, 'sent', 'digest-receipt')""",
            {"id": f"digest-{platform}", "digest": LEGACY_DIGEST},
        )


async def check_digest_history(store):
    history = await store.query(
        "SELECT channel_id, text FROM @channel_messages WHERE direction = 'outgoing' AND call_id = 'digest' ORDER BY channel_id"
    )
    assert [(row["channel_id"], row["text"]) for row in history] == [
        ("legacy-github", LEGACY_DIGEST),
        ("legacy-qq", "[QQ rich or quoted reply]"),
    ]
    assert [row["text"] for row in await store.query("SELECT text FROM @channel_sends WHERE call_id = 'digest'")] == [
        LEGACY_DIGEST,
        LEGACY_DIGEST,
    ]
    plain = await store.query("SELECT text FROM @channel_messages WHERE delivery_id = 'delivered'")
    assert plain[0]["text"] == "Legacy reply"


async def check_legacy_history(store, envelopes, *, include_missing_source=True):
    rows = await store.query(
        """SELECT message.*, private.context, private.reply_sequence FROM @channel_messages message
           LEFT JOIN @channel_message_contexts private ON private.message_id = message.id ORDER BY sequence"""
    )
    assert len(rows) == (6 if include_missing_source else 5)
    for row in rows[:4]:
        platform = row["channel_id"].removeprefix("legacy-")
        assert row["external_message_id"] == f"{platform}-input"
        assert row["context"] == envelopes.get(platform)
        assert row["sent_at"] == parse_timestamp("2026-01-01T06:00:00Z")
        assert "qq_context" not in row["structured"] and "omit this" not in row["structured"]
        assert json.loads(row["attachments"])[0]["filename"] == "photo.png"
        assert row["id"].startswith("chmsg_")
    qq = next(row for row in rows if row["external_message_id"] == "qq-input")
    assert qq["reply_sequence"] == 7
    assert store.qq_message_context(
        {"organization_id": "migration-org", "id": "legacy-qq", "app_id": "qq-bot"},
        "qq-input",
        qq["context"],
    ) == {"url": "private"}
    for platform in ("weixin", "connector"):
        assert (
            store.unseal(
                "migration-org",
                f"channels.{platform}_messages",
                "context",
                f"legacy-{platform}:{platform}-input",
                envelopes[platform],
            )
            == b'{"url":"private"}'
        )
    anchored = rows[4]
    assert anchored["direction"] == "outgoing" and anchored["text"] == "Legacy reply"
    assert anchored["sent_at"] == qq["sent_at"] and anchored["reply_to_message_id"] == "qq-input"
    if include_missing_source:
        standalone = rows[5]
        assert standalone["sent_at"] > anchored["sent_at"]
    assert anchored["delivery_id"] == "delivered" and anchored["call_id"] == "send"
    assert len(await store.query("SELECT * FROM @channel_sends")) == (4 if include_missing_source else 2)
    directory = await store.query(
        "SELECT * FROM @channel_conversations WHERE channel_id = 'legacy-qq' AND conversation_id = 'peer'"
    )
    assert directory[0]["latest_message_id"] == anchored["id"] and directory[0]["name"] == "qq chat"


def test_unified_migration_backfills_round_trips_and_cascades(channels_database_url, channel_storage):
    settings = Database(url=SecretStr(channels_database_url))
    store = store_for(channel_storage)

    def inspect(connection, statement, params=None):
        return connection.execute(text(statement), params)

    async def check_and_close(envelopes, *, delete=False):
        await check_legacy_history(store, envelopes, include_missing_source=False)
        if delete:
            (account,) = await store.query("SELECT * FROM @channel_accounts WHERE id = 'legacy-qq'")
            await store.query("DELETE FROM @qq_accounts WHERE id = 'legacy-qq'")
            await store.record_outbound(account, "private", "peer", "after removal", "ack")
            assert not await store.query("SELECT id FROM @channel_messages WHERE channel_id = 'legacy-qq'")
            assert not await store.query("SELECT name FROM @channel_conversations WHERE channel_id = 'legacy-qq'")
            assert len(await store.query("SELECT message_id FROM @channel_message_contexts")) == 2
            assert not await store.query("SELECT id FROM @channel_deliveries WHERE channel_id = 'legacy-qq'")
        await channel_storage.close()

    with apps.migration_connection(settings, OSS, database) as config:
        connection = config.attributes["connection"]
        command.downgrade(config, "b87158095592")
        try:
            envelopes = seed_legacy_history(
                lambda sql, params: inspect(connection, sql, params), database.name, store, include_missing_source=False
            )
            connection.commit()
            command.upgrade(config, "head")
            for platform in LEGACY_PLATFORMS:
                assert (
                    inspect(
                        connection, "SELECT to_regclass(:name)", {"name": database.name(f"{platform}_messages")}
                    ).scalar()
                    is None
                )
            connection.commit()
            asyncio.run(check_and_close(envelopes))
            command.downgrade(config, "b87158095592")
            (payload, sequence) = inspect(
                connection, f"SELECT payload, reply_sequence FROM {database.name('qq_messages')}"
            ).one()
            assert sequence == 7 and json.loads(payload)["qq_context"] == envelopes["qq"]
            for platform in ("weixin", "connector"):
                assert (
                    inspect(connection, f"SELECT context FROM {database.name(f'{platform}_messages')}").scalar_one()
                    == envelopes[platform]
                )
            assert (
                inspect(connection, "SELECT to_regclass(:name)", {"name": database.name("channel_messages")}).scalar()
                is None
            )
            connection.commit()
        finally:
            connection.rollback()
            command.upgrade(config, "head")
    asyncio.run(check_and_close(envelopes, delete=True))


def test_unified_migration_round_trips_legacy_qq_digests(channels_database_url, channel_storage):
    settings = Database(url=SecretStr(channels_database_url))
    store = store_for(channel_storage)

    async def check_and_close():
        try:
            await check_digest_history(store)
        finally:
            await channel_storage.close()

    with apps.migration_connection(settings, OSS, database) as config:
        connection = config.attributes["connection"]
        command.downgrade(config, "b87158095592")
        try:

            def execute(sql, values):
                return connection.execute(text(sql), values)

            seed_legacy_history(execute, database.name, store, include_missing_source=False)
            seed_digest_sends(execute, database.name)
            connection.commit()
            command.upgrade(config, "head")
            asyncio.run(check_and_close())
            command.downgrade(config, "b87158095592")
            assert connection.scalar(text(f"SELECT version_num FROM {database.version_table}")) == "b87158095592"
            connection.commit()
        finally:
            connection.rollback()
            command.upgrade(config, "head")
    asyncio.run(check_digest_history(store))


@pytest.mark.parametrize(
    "source",
    [
        "proactive",
        "direct-http",
        "rich",
        "missing-ledger",
        "unsent-ledger",
        "mismatched-receipt",
        "missing-source",
        "delayed-acknowledgment",
    ],
)
def test_unified_migration_refuses_unrecoverable_outgoing_history(
    channels_database_url, channel_storage, source, monkeypatch
):
    store = store_for(channel_storage)
    settings = Database(url=SecretStr(channels_database_url))
    original = "2026-01-01T10:00:00Z"
    middle = "2026-01-01T10:05:00Z"
    ack = "2026-01-01T10:10:00Z" if source == "delayed-acknowledgment" else original
    monkeypatch.setattr(accounts_module, "datetime", SimpleNamespace(now=lambda _: parse_timestamp(ack)))

    async def write_outgoing():
        await store.query("INSERT INTO @qq_accounts VALUES ('channel', 'org', 'workspace', 'Bot', 'bot', 'secret', 1)")
        (account,) = await store.query("SELECT * FROM @channel_accounts")
        assert await store.receive(incoming("source").model_copy(update={"timestamp": original}), "secret")
        if source == "delayed-acknowledgment":
            assert await store.receive(incoming("middle").model_copy(update={"timestamp": middle}), "secret")
        if source in {"proactive", "direct-http"}:
            await store.record_outbound(
                account,
                "private",
                "user",
                "display text",
                "receipt",
                reply_to_message_id="source" if source == "direct-http" else None,
            )
        else:
            await store.query(
                """INSERT INTO @channel_deliveries
                   (id, workspace_id, route_id, binding_id, agent_id, channel_id, account_id, kind,
                    conversation_id, message_id, destination)
                   VALUES ('delivery', 'workspace', 'route', 'binding', 'agent', 'channel', 'bot', 'private',
                           'user', 'source', 'destination')"""
            )
            await store.query(
                "INSERT INTO @channel_sends (delivery_id, call_id, text, status) VALUES ('delivery', 'call', ?, 'sending')",
                LEGACY_DIGEST if source == "rich" else "display text",
            )
            await store.finish_send(account, "delivery", "call", "sent", "receipt", "display text")
            if source == "missing-ledger":
                await store.query("DELETE FROM @channel_sends")
            elif source == "unsent-ledger":
                await store.query("UPDATE @channel_sends SET status = 'failed'")
            elif source == "mismatched-receipt":
                await store.query("UPDATE @channel_sends SET message_id = 'different'")
            elif source == "missing-source":
                await store.query("DELETE FROM @channel_messages WHERE direction = 'incoming'")
        await channel_storage.close()

    asyncio.run(write_outgoing())
    with apps.migration_connection(settings, OSS, database) as config:
        connection = config.attributes["connection"]
        tables = (
            "channel_messages",
            "channel_conversations",
            "channel_message_contexts",
            "channel_sends",
            "channel_deliveries",
        )

        def snapshot():
            return {
                table: connection.execute(text(f"SELECT * FROM {database.name(table)} ORDER BY 1, 2")).all()
                for table in tables
            }

        before = snapshot()
        version_sql = text(f"SELECT version_num FROM {database.version_table}")
        before_revision = connection.scalar(version_sql)
        if source == "delayed-acknowledgment":
            timeline = sorted(before["channel_messages"], key=lambda row: row.sequence)
            assert [(row.external_message_id, row.sent_at) for row in timeline] == [
                ("source", parse_timestamp(original)),
                ("middle", parse_timestamp(middle)),
                ("receipt", parse_timestamp(ack)),
            ]
            (send,) = before["channel_sends"]
            assert (send.status, send.text, send.message_id) == ("sent", "display text", "receipt")
        connection.commit()
        with pytest.raises(RuntimeError, match="outgoing messages cannot be reconstructed"):
            command.downgrade(config, "b87158095592")
        connection.rollback()
        assert snapshot() == before
        assert connection.scalar(version_sql) == before_revision
        for platform in LEGACY_PLATFORMS:
            assert (
                connection.scalar(text("SELECT to_regclass(:name)"), {"name": database.name(f"{platform}_messages")})
                is None
            )
        assert (
            connection.scalar(
                text(f"SELECT text FROM {database.name('channel_messages')} WHERE direction = 'outgoing'")
            )
            == "display text"
        )
        assert connection.scalar(text(f"SELECT count(*) FROM {database.name('channel_conversations')}")) == 1
        assert connection.scalar(text(f"SELECT count(*) FROM {database.name('channel_message_contexts')}")) == 0


@pytest.mark.parametrize("rich", [False, True])
def test_sqlite_import_backfills_unified_history(channels_database_url, channel_storage, tmp_path, rich):
    store = store_for(channel_storage)
    path = tmp_path / "channels.sqlite"
    with closing(sqlite3.connect(path)) as source:
        unchanged = [
            (
                name,
                [
                    column.name
                    for column in database.metadata.tables[database.name(name)].c
                    if column.identity is None and column.name != "webhook_secret"
                ],
            )
            for name in UNCHANGED_TABLES
        ]
        for name, columns in unchanged:
            source.execute(f"CREATE TABLE {name} ({', '.join(columns)})")
        for platform in LEGACY_PLATFORMS:
            source.execute(f"CREATE TABLE {platform}_messages ({', '.join(legacy_message_columns(platform))})")
        envelopes = seed_legacy_history(source.execute, lambda name: name, store)
        if rich:
            seed_digest_sends(source.execute, lambda name: name)
        source.commit()

    counts = import_sqlite(path, channels_database_url)
    assert all(counts[f"{platform}_messages"] == 1 for platform in LEGACY_PLATFORMS)
    assert counts["channel_sends"] == (6 if rich else 4)
    asyncio.run(check_digest_history(store) if rich else check_legacy_history(store, envelopes))
    with pytest.raises(ValueError, match="must be empty"):
        import_sqlite(path, channels_database_url)

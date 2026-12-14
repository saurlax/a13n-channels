import asyncio
import base64
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace

import pytest
from a13n_harness.plugin_factories import build_harness_plugin_factory_catalog
from a13n_service.infra.crypto import KeyRing
from a13n_service.infra.errors import ServiceError
from a13n_service.infra.tasks import Tasks
from a13n_service.tenancy.authorize import WorkspaceScope
from pydantic import SecretStr

from a13n_channels import app
from a13n_channels.channels.qq import QQCreate
from a13n_channels.channels.qq_content import QQMedia, QQReply
from a13n_channels.messages import ChannelMessage


def test_qq_accounts_and_messages_are_owned_by_the_workspace(monkeypatch, channel_storage):
    allowed = True
    stopped = asyncio.Event()
    stored = asyncio.Event()
    received = ChannelMessage(
        id="msg-1",
        channel_id="placeholder",
        kind="private",
        conversation_id="user-1",
        sender_id="user-1",
        text="hello",
        timestamp="2026-11-18T00:00:00Z",
    )

    @asynccontextmanager
    async def short_session(_storage):
        async def execute(_statement):
            return SimpleNamespace(all=lambda: [("ws_qq", "org_qq", {"app_plugins": {"enabled": [app.APP_ID]}})])

        yield SimpleNamespace(execute=execute)

    async def authorize(_session, actor, workspace_id, verb):
        assert actor == "writer"
        assert verb == "write"
        if not allowed:
            raise ServiceError("forbidden", "Workspace write required")
        return WorkspaceScope("org_qq", workspace_id)

    class QQFixture:
        def __init__(self, _http, channel_id, credentials):
            self.channel_id = channel_id
            self.credentials = credentials

        async def listen(self, receive, status):
            assert self.credentials.app_secret.get_secret_value() in {"qq-secret", "updated"}
            try:
                status("connected")
                if self.credentials.app_id == "10001":
                    incoming = received.model_copy(update={"channel_id": self.channel_id})
                    await receive(incoming)
                    await receive(incoming)
                    stored.set()
                await asyncio.Future()
            finally:
                stopped.set()

        async def reply(self, incoming, text, sequence, **options):
            assert incoming.id == "msg-1"
            assert incoming.channel_id == self.channel_id
            if options:
                assert text is None
                assert options["rich"].url == "https://assets.example.com/photo.png"
            else:
                assert text == "world"
            return f"sent-{sequence}"

    monkeypatch.setattr(app, "QQConnection", QQFixture)
    monkeypatch.setattr(app, "short_session", short_session)
    monkeypatch.setattr(app, "workspace_scope", authorize)
    definition = app.definition()
    keys = KeyRing(active_key_id="test", keys={"test": SecretStr(base64.b64encode(b"k" * 32).decode())})
    runtime = SimpleNamespace(
        storage=channel_storage,
        keys=keys,
        tasks=Tasks(),
        plugins=build_harness_plugin_factory_catalog(plugin_keys=(app.APP_ID, "saurlax.channels.delivery")),
    )
    store = app.Accounts(channel_storage, keys)
    routes = {route.name: route for route in definition.routers[0].routes}
    endpoints = {name: route.endpoint for name, route in routes.items()}

    async def exercise():
        nonlocal allowed
        assert routes["list_qq_accounts"].path == "/api/v1/apps/saurlax.channels/qq/accounts"
        assert (await endpoints["list_qq_accounts"]("ws_qq")).model_dump() == {"configured": False, "accounts": []}
        async with AsyncExitStack() as stack:
            await definition.startup(runtime, stack)
            await definition.sweeps[0].run(runtime, "org_qq")
            list_accounts = endpoints["list_qq_accounts"]
            create = endpoints["add_qq_account"]
            rename = endpoints["rename_channel_account"]
            update = endpoints["update_qq_account"]
            delete = endpoints["delete_qq_account"]
            messages = endpoints["list_qq_messages"]
            reply = endpoints["reply_to_qq_message"]
            body = QQCreate(name="Test QQ", app_id="10001", app_secret="qq-secret")
            allowed = False
            with pytest.raises(ServiceError, match="Workspace write required"):
                await create(body, runtime, "writer", "ws_qq")
            allowed = True
            account = await create(body, runtime, "writer", "ws_qq")
            assert "app_secret" not in account.model_dump()
            assert "qq-secret" not in (await store.query("SELECT app_secret FROM @qq_accounts"))[0]["app_secret"]
            with pytest.raises(ServiceError, match="already registered"):
                await create(body, runtime, "writer", "ws_qq")
            await asyncio.wait_for(stored.wait(), timeout=2)
            listed = (await list_accounts("ws_qq")).accounts[0]
            assert listed.state == "connected"
            assert (await endpoints["list_channel_accounts"]("ws_qq")).accounts[0].conversation_kinds == (
                "private",
                "group",
                "guild",
                "guild_dm",
            )
            assert (await list_accounts("ws_other")).accounts == []
            new_name = app.ChannelRename(name="  QQ support  ")
            allowed = False
            with pytest.raises(ServiceError, match="Workspace write required"):
                await rename(account.id, new_name, runtime, "writer", "ws_qq")
            allowed = True
            with pytest.raises(ServiceError, match="channel"):
                await rename(account.id, new_name, runtime, "writer", "ws_other")
            assert (await list_accounts("ws_qq")).accounts[0].name == account.name
            assert (await rename(account.id, new_name, runtime, "writer", "ws_qq")).name == "QQ support"
            renamed = (await endpoints["list_channel_accounts"]("ws_qq")).accounts[0]
            assert (renamed.id, renamed.name, renamed.account_id, renamed.state) == (
                account.id,
                "QQ support",
                account.app_id,
                "connected",
            )
            with pytest.raises(ServiceError, match="qq_channel"):
                await messages(account.id, "ws_other")
            with pytest.raises(ServiceError, match="qq_channel"):
                await delete(account.id, runtime, "writer", "ws_other")
            assert [item.id for item in await messages(account.id, "ws_qq")] == ["msg-1"]
            for sequence in (1, 2):
                receipt = await reply(account.id, QQReply(text="world"), runtime, "writer", "ws_qq", "msg-1")
                assert receipt == {"message_id": f"sent-{sequence}"}
            image = QQReply(rich=QQMedia(type="media", url="https://assets.example.com/photo.png"))
            assert await reply(account.id, image, runtime, "writer", "ws_qq", "msg-1") == {"message_id": "sent-3"}
            transcript = await endpoints["list_conversation_messages"]("ws_qq", account.id, "private", "user-1")
            assert [(item.direction, item.text, item.reply_to_message_id) for item in transcript.messages] == [
                ("incoming", "hello", None),
                ("outgoing", "world", "msg-1"),
                ("outgoing", "world", "msg-1"),
                ("outgoing", "[QQ image]", "msg-1"),
            ]
            with pytest.raises(ServiceError, match="AppSecret is required"):
                await update(account.id, app.QQEdit(app_id="10002"), runtime, "writer", "ws_qq")
            edited = await update(
                account.id, app.QQEdit(app_id="10002", app_secret="updated"), runtime, "writer", "ws_qq"
            )
            assert (edited.id, edited.name, edited.app_id) == (account.id, new_name.name, "10002")
            await asyncio.wait_for(stopped.wait(), timeout=2)
            assert await messages(account.id, "ws_qq") == []
            assert (await endpoints["list_channel_conversations"]("ws_qq")).conversations == []
            with pytest.raises(ServiceError, match="qq_message"):
                await reply(account.id, QQReply(text="world"), runtime, "writer", "ws_qq", "msg-1")
            assert [
                row["external_message_id"]
                for row in await store.query(
                    "SELECT external_message_id FROM @channel_messages WHERE direction = 'incoming'"
                )
            ] == ["msg-1"]
            await delete(account.id, runtime, "writer", "ws_qq")
            assert await store.query("SELECT id FROM @channel_messages") == []
            assert (await list_accounts("ws_qq")).accounts == []

    asyncio.run(exercise())

import asyncio
import base64
import json
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace

import httpx
import pytest
from a13n_harness.plugin_factories import build_harness_plugin_factory_catalog
from a13n_service.infra.crypto import KeyRing
from a13n_service.infra.errors import ServiceError
from a13n_service.infra.tasks import Tasks
from a13n_service.tenancy.authorize import WorkspaceScope
from pydantic import SecretStr

from a13n_channels import app
from a13n_channels.channels.weixin import PairingPoll, PairingSave, WeixinCreate
from a13n_channels.messages import TextReply


@pytest.mark.parametrize("new_channel", [False, True])
def test_weixin_pairing_and_text_exchange(monkeypatch, new_channel, channel_storage):
    polled = asyncio.Event()
    wx_token = "fixture-token"
    context = "fixture-context"
    upstream_starts = 0

    async def upstream(request):
        nonlocal upstream_starts
        match request.url.path.removeprefix("/ilink/bot/"):
            case "get_bot_qrcode":
                assert request.url.params["bot_type"] == "3"
                assert json.loads(request.content) == {"local_token_list": []}
                return httpx.Response(200, json={"qrcode": "opaque", "qrcode_img_content": "https://weixin.qq.com/qr"})
            case "get_qrcode_status":
                assert request.url.params["qrcode"] == "opaque"
                if "verify_code" not in request.url.params:
                    return httpx.Response(200, json={"status": "need_verifycode"})
                assert request.url.params["verify_code"] == "1234"
                return httpx.Response(
                    200,
                    json={
                        "status": "confirmed",
                        "ilink_bot_id": "bot1",
                        "bot_token": wx_token,
                        "baseurl": "https://ilinkai.weixin.qq.com",
                    },
                )
            case "msg/notifystart":
                upstream_starts += 1
                return httpx.Response(200, json={})
            case "getupdates":
                assert request.headers["Authorization"] == f"Bearer {wx_token}"
                if json.loads(request.content)["get_updates_buf"] == "cursor-1":
                    polled.set()
                    return httpx.Response(200, json={"ret": -14})
                return httpx.Response(
                    200,
                    json={
                        "get_updates_buf": "cursor-1",
                        "msgs": [
                            {
                                "message_type": 1,
                                "message_id": 42,
                                "from_user_id": "user1",
                                "to_user_id": "bot1",
                                "create_time_ms": 1763424000000,
                                "context_token": context,
                                "item_list": [{"type": 1, "text_item": {"text": "hello"}}],
                            }
                        ],
                    },
                )
            case "sendmessage":
                body = json.loads(request.content)["msg"]
                assert body["context_token"] == context
                assert body["to_user_id"] == "user1"
                assert body["item_list"] == [{"type": 1, "text_item": {"text": "reply"}}]
                return httpx.Response(200, json={})
            case _:
                raise AssertionError("Unexpected upstream request")

    @asynccontextmanager
    async def short_session(_storage):
        async def execute(_statement):
            return SimpleNamespace(all=lambda: [("ws_wx", "org", {"app_plugins": {"enabled": [app.APP_ID]}})])

        yield SimpleNamespace(execute=execute)

    async def authorize(_session, actor, workspace, verb):
        assert actor.id in {"writer", "other-writer"} and verb == "write"
        return WorkspaceScope("org", workspace)

    def client(**kwargs):
        return httpx.AsyncClient(**kwargs, transport=httpx.MockTransport(upstream))

    monkeypatch.setattr(app, "httpx", SimpleNamespace(AsyncClient=client, HTTPError=httpx.HTTPError))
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
    endpoints = {route.name: route.endpoint for route in definition.routers[0].routes}

    async def exercise():
        async with AsyncExitStack() as stack:
            await definition.startup(runtime, stack)
            await definition.sweeps[0].run(runtime, "org")
            writer = SimpleNamespace(id="writer")
            workspace = (runtime, writer, "ws_wx")
            list_accounts = endpoints["list_channel_accounts"]
            if new_channel:
                begin = endpoints["start_new_weixin_pairing"]
                poll = endpoints["poll_new_weixin_pairing"]
                save = endpoints["save_new_weixin_pairing"]
                cancel = endpoints["cancel_new_weixin_pairing"]
                channel_args = ()
                discarded = await begin(*workspace)
                await cancel(discarded.login_id, *workspace)
                assert (await poll(PairingPoll(login_id=discarded.login_id), *workspace)).status == "expired"
            else:
                account = await endpoints["add_weixin_channel"](WeixinCreate(name="Weixin"), *workspace)
                assert account.platform == "weixin" and account.state == "login_required"
                begin = endpoints["start_weixin_pairing"]
                poll = endpoints["poll_weixin_pairing"]
                save = endpoints["save_weixin_pairing"]
                channel_args = (account.id,)
                with pytest.raises(ServiceError, match="weixin_channel"):
                    await begin(account.id, runtime, writer, "ws_other")

            start = await begin(*channel_args, *workspace)
            assert start.qr_image.startswith("data:image/svg+xml;base64,")
            check = PairingPoll(login_id=start.login_id)
            assert (await poll(*channel_args, check, *workspace)).status == "need_verifycode"
            proof = PairingPoll(login_id=start.login_id, verify_code="1234")
            assert (await poll(*channel_args, proof, *workspace)).status == "confirmed"
            unpaired = (await list_accounts("ws_wx")).accounts
            if new_channel:
                assert unpaired == []
                other = SimpleNamespace(id="other-writer")
                assert (await poll(check, runtime, other, "ws_wx")).status == "expired"
                assert (await poll(check, runtime, writer, "ws_other")).status == "expired"
                with pytest.raises(ServiceError, match="channel name"):
                    await save(PairingSave(login_id=start.login_id), *workspace)
            else:
                assert unpaired[0].account_id is None
                assert unpaired[0].conversation_kinds == ("private",)
                await endpoints["rename_channel_account"](
                    account.id, app.ChannelRename(name="Weixin support"), *workspace
                )
            final = PairingSave(login_id=start.login_id, name="Weixin" if new_channel else None)
            assert (await save(*channel_args, final, *workspace)).status == "confirmed"
            assert (await poll(*channel_args, proof, *workspace)).status == "expired"
            await asyncio.wait_for(polled.wait(), timeout=2)
            listed = (await endpoints["list_channel_accounts"]("ws_wx")).accounts
            assert len(listed) == 1
            account = listed[0]
            assert account.name == ("Weixin" if new_channel else "Weixin support")
            assert account.account_id == "bot1" and account.state == "login_required"
            messages = await endpoints["list_weixin_messages"](account.id, "ws_wx")
            assert [message.text for message in messages] == ["hello"]
            assert context not in messages[0].model_dump_json()
            assert wx_token not in (await store.query("SELECT credentials FROM @weixin_accounts"))[0]["credentials"]
            assert context not in (await store.query("SELECT context FROM @channel_message_contexts"))[0]["context"]
            receipt = await endpoints["reply_to_weixin_message"](
                account.id, TextReply(text="reply"), *workspace, messages[0].id
            )
            assert receipt["message_id"].startswith("wxmsg_")
            transcript = await endpoints["list_conversation_messages"]("ws_wx", account.id, "private", "user1")
            assert [(item.direction, item.text, item.reply_to_message_id) for item in transcript.messages] == [
                ("incoming", "hello", None),
                ("outgoing", "reply", messages[0].id),
            ]
            assert context not in transcript.model_dump_json()
            assert upstream_starts == 1
            await endpoints["delete_weixin_channel"](account.id, *workspace)
            assert (await endpoints["list_channel_accounts"]("ws_wx")).accounts == []
            assert await store.query("SELECT id FROM @channel_messages") == []

    asyncio.run(exercise())

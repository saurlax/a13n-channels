import asyncio
import json
from unittest.mock import Mock

import httpx
import pytest
from a13n_service.infra.errors import ServiceError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from a13n_channels.channels.github import GitHubBinding, GitHubConnection, GitHubCredentials
from a13n_channels.routing import Route, Source, select_route, validate_route

CURSOR = "2026-11-19T01:00:00Z"
AUTHOR = {"id": 7, "login": "caller", "type": "User"}


@pytest.mark.parametrize("app", [False, True])
def test_github_bind_poll_and_reply(app):
    async def exercise():
        credentials = {"token": "ghp_fake"}
        if app:
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            credentials = {
                "app_id": "12",
                "installation_id": "34",
                "private_key": key.private_bytes(
                    serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
                ).decode(),
            }
        body = GitHubCredentials(**credentials)
        repo = {"id": 1, "full_name": "owner/repo"}
        issue = {
            "id": 2,
            "number": 42,
            "pull_request": {},
            "created_at": CURSOR,
            "user": AUTHOR,
            "body": "",
            "title": "Update documentation",
        }
        posted = []

        def request(req):
            assert req.url.host == "api.github.com"
            path = req.url.path
            if path in {"/app", "/app/installations/34/access_tokens"}:
                assert app and req.headers["Authorization"].startswith("Bearer ey")
                value = (
                    {"id": 12, "slug": "channel"}
                    if path == "/app"
                    else {"token": "installation-token", "expires_at": "2099-01-01T00:00:00Z"}
                )
                return httpx.Response(200, json=value)
            assert req.headers["Authorization"] == ("Bearer installation-token" if app else "Bearer ghp_fake")
            if req.method == "POST":
                assert path == "/repos/owner/repo/issues/42/comments"
                posted.append(json.loads(req.content))
                return httpx.Response(201, json={"id": 123})
            if path == "/notifications":
                assert not app
                return httpx.Response(
                    200,
                    headers={"X-Poll-Interval": "90"},
                    json=[
                        {
                            "repository": repo,
                            "subject": {
                                "type": "PullRequest",
                                "url": "https://api.github.com/repos/owner/repo/pulls/42",
                            },
                        }
                    ],
                )
            values = {
                "/user": {"id": 9, "login": "channel"},
                "/users/caller": AUTHOR,
                "/repos/owner/repo": repo,
                "/repos/owner/repo/issues/42": issue,
                "/repos/owner/repo/issues/42/comments": [
                    {"id": 3, "created_at": CURSOR, "user": AUTHOR, "body": "@channel hello"},
                    {
                        "id": 4,
                        "created_at": CURSOR,
                        "user": {"id": 8, "login": "channel[bot]" if app else "channel"},
                        "body": "self",
                    },
                ],
                "/repos/owner/repo/pulls/42": {},
                "/repos/owner/repo/pulls/42/comments": [],
                "/repos/owner/repo/pulls/42/reviews": [],
            }
            return httpx.Response(200, json=values[path])

        async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as http:
            connection = GitHubConnection(http, "gh_channel", body)
            binding = await connection.bind()
            if app:
                message = connection.webhook_message(
                    binding,
                    "issue_comment",
                    {
                        "action": "created",
                        "repository": repo,
                        "issue": issue,
                        "comment": {"id": 3, "created_at": CURSOR, "user": AUTHOR, "body": "@channel hello"},
                    },
                )
                connection = GitHubConnection(http, "gh_channel", binding)
            else:
                messages = [item async for item in connection.poll(binding, CURSOR, {"owner/repo"})]
                assert len(messages) == 1
                message = messages[0]
            assert (message.kind, message.conversation_id, message.bot_mentioned) == (
                "pull_request",
                "owner/repo#42",
                True,
            )
            assert message.structured == {"conversation_name": "Update documentation"}
            assert await connection.reply(message, "reply") == "123"
            assert posted == [{"body": "reply"}]

    asyncio.run(exercise())


def test_github_route_filter_requires_both_repository_and_user():
    source = Source(
        channel_id="github-test",
        kind="issue",
        conversation_id="*",
        repository="Owner/Repo",
    )
    route = Route(
        id="test",
        binding_id="binding",
        principal_id="owner",
        name="Test",
        agent_id="agent",
        sources=[source],
        allowed_users={"github-test": ["Alice"]},
    )
    other = route.model_copy(update={"id": "other", "allowed_users": {"github-test": ["bob"]}})
    validate_route(other, [route], other.id, {"github-test"})
    with pytest.raises(ServiceError, match="already belongs"):
        validate_route(route, [route], "duplicate", {"github-test"})
    assert select_route([route, other], "github-test", "issue", "owner/repo#7", sender_id="ALICE") == route
    assert select_route([route, other], "github-test", "issue", "owner/repo#7", sender_id="bob") == other
    assert select_route([route], "github-test", "issue", "owner/other#7", sender_id="alice") is None
    assert select_route([route], "github-test", "issue", "owner/repo#7", sender_id="unknown") is None
    assert (
        select_route(
            [route.model_copy(update={"sources": [source.model_copy(update={"repository": None})]})],
            "github-test",
            "issue",
            "owner/repo#7",
            sender_id="alice",
        )
        is None
    )


@pytest.fixture
def webhook_message():
    binding = GitHubBinding(
        app_id="12", installation_id="34", private_key="test-private", identity="12:34", login="channel[bot]"
    )
    connection = GitHubConnection(Mock(spec=httpx.AsyncClient), "gh_channel", binding)
    item = {
        "id": 2,
        "number": 42,
        "title": "Update documentation",
        "body": "@channel hello",
        "created_at": CURSOR,
        "updated_at": CURSOR,
        "user": AUTHOR,
    }

    def project(event, action, **fields):
        payload = {
            "action": action,
            "sender": AUTHOR,
            "repository": {"id": 1, "full_name": "owner/repo"},
            "installation": {"id": 34},
            "pull_request": item,
        }
        key = {"issues": "issue", "pull_request_review": "review"}.get(event, "pull_request")
        payload[key] = {**item, **fields}
        return connection.webhook_message(binding, event, payload)

    return project


def test_draft_waits_for_review(webhook_message):
    assert webhook_message("pull_request", "opened", draft=True) is None
    ready = webhook_message("pull_request", "ready_for_review", draft=False)
    assert ready.kind == "pull_request" and ready.bot_mentioned
    assert ready.conversation_id == "owner/repo#42"


@pytest.mark.parametrize("body", [None, "", "  \n "])
def test_empty_github_descriptions_and_review_verdicts(webhook_message, body):
    for event in ("issues", "pull_request"):
        assert webhook_message(event, "opened", body=body).text == "Update documentation"
    assert webhook_message("pull_request_review", "submitted", body=body, state="commented") is None
    for verdict in ("approved", "changes_requested"):
        review = webhook_message("pull_request_review", "submitted", body=body, state=verdict)
        assert review.text == verdict and not review.bot_mentioned

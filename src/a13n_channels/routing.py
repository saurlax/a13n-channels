"""Workspace source rules and the durable queue for matched incoming messages."""

import json
from collections.abc import Mapping
from hashlib import sha256
from itertools import combinations
from typing import Annotated, Literal

from a13n_service.infra.errors import ServiceError
from a13n_service.tenancy.authorize import Verb
from pydantic import BaseModel, Field, StringConstraints, model_validator

from a13n_channels.channels.github import GITHUB_KINDS, RepositoryName
from a13n_channels.channels.mqtt import matches_topic, valid_publish_topic, valid_subscription_filter
from a13n_channels.database import QuerySession
from a13n_channels.messages import ChannelMessage

type Choice = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
type PrincipalId = Annotated[str, StringConstraints(min_length=1, max_length=72)]
type ThreadPolicy = Literal["conversation", "sender", "fixed", "message"]
type Kind = Literal["private", "group", "guild", "guild_dm", "channel", "thread", "issue", "pull_request", "topic", "*"]

MULTIPARTY_KINDS = {"group", "guild", "channel", "thread", "issue", "pull_request"}


class Source(BaseModel, frozen=True):
    channel_id: Choice
    kind: Kind
    conversation_id: Choice
    mentions_only: bool = False
    repository: RepositoryName | None = None

    @model_validator(mode="after")
    def validate_wildcard(self) -> "Source":
        if self.repository and (
            self.channel_id == "*" or self.kind not in {"*", *GITHUB_KINDS} or self.conversation_id != "*"
        ):
            raise ValueError("A repository requires a GitHub account and repository-level conversation matching.")
        if self.kind == "*" and self.conversation_id != "*":
            raise ValueError("An exact conversation requires a conversation type.")
        if self.kind == "topic" and self.conversation_id != "*" and not valid_subscription_filter(self.conversation_id):
            raise ValueError("Enter a valid MQTT subscription filter.")
        if self.mentions_only and self.kind not in MULTIPARTY_KINDS:
            raise ValueError("Mention filtering requires a group or channel conversation type.")
        return self

    @property
    def address(self) -> tuple[str, str, str, str | None]:
        return self.channel_id, self.kind, self.conversation_id, self.repository.lower() if self.repository else None

    @property
    def specificity(self) -> tuple[int, bool, bool, bool]:
        conversation = 0
        if self.conversation_id != "*":
            conversation = 1 if self.kind == "topic" and any(c in self.conversation_id for c in "+#") else 2
        return (conversation, self.repository is not None, self.channel_id != "*", self.kind != "*")

    def matches(self, channel_id: str, kind: str, conversation_id: str) -> bool:
        return (
            self.channel_id in {"*", channel_id}
            and self.kind in {"*", kind}
            and (
                self.conversation_id in {"*", conversation_id}
                or (self.kind == "topic" and matches_topic(self.conversation_id, conversation_id))
            )
            and (
                self.repository is None
                or (kind in GITHUB_KINDS and conversation_id.rpartition("#")[0].lower() == self.repository.lower())
            )
        )


class SenderIdentities(BaseModel, extra="forbid"):
    default_principal_id: PrincipalId | None = None
    senders: dict[Choice, Annotated[dict[Choice, PrincipalId], Field(min_length=1, max_length=100)]] = Field(
        default_factory=dict, max_length=100
    )

    @property
    def principals(self) -> set[str]:
        ids = {principal for users in self.senders.values() for principal in users.values()}
        return ids | {self.default_principal_id} if self.default_principal_id else ids


class RouteInput(BaseModel):
    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)]
    agent_id: Choice
    enabled: bool = True
    sources: list[Source] = Field(min_length=1, max_length=100)
    thread_policy: ThreadPolicy = "conversation"
    context_idle_seconds: int = Field(default=3600, strict=True, ge=1, le=2**53 - 1)
    fixed_thread_id: Choice | None = None
    multiparty_messages: Literal["all", "mentions"] | None = None
    wake_agent_id: Choice | None = None
    mqtt_reply_topic: Choice | None = None
    allowed_users: dict[Choice, Annotated[list[Choice], Field(min_length=1, max_length=100)]] = Field(
        default_factory=dict, max_length=100
    )
    sender_identities: SenderIdentities | None = None

    def sender_ids(self, channel_id: str) -> dict[str, str] | list[str] | None:
        if self.sender_identities is not None:
            return self.sender_identities.senders.get(channel_id)
        return self.allowed_users.get(channel_id)

    def matches_sender(self, source: Source, channel_id: str, kind: str, sender_id: str | None) -> bool:
        users = self.sender_ids(channel_id)
        if kind in GITHUB_KINDS:
            return bool(source.repository and users and (sender_id or "").lower() in {user.lower() for user in users})
        if self.sender_identities is not None:
            return self.sender_identities.default_principal_id is not None or bool(users and sender_id in users)
        return users is None or sender_id in users

    @model_validator(mode="after")
    def unique_sources(self) -> "RouteInput":
        if self.fixed_thread_id is not None and self.thread_policy != "fixed":
            raise ValueError("A Thread ID requires the fixed Thread policy.")
        if self.mqtt_reply_topic is not None and not valid_publish_topic(self.mqtt_reply_topic):
            raise ValueError("Enter a valid MQTT reply topic.")
        if self.wake_agent_id == self.agent_id:
            raise ValueError("Choose a different wake Agent from the target Agent.")
        if self.sender_identities is not None:
            if self.allowed_users or not self.sender_identities.principals:
                raise ValueError("Choose at least one execution identity and remove the legacy allowlist.")
            if self.fixed_thread_id:
                raise ValueError(
                    "Execution identities require a thread managed by the route. Clear the fixed Thread ID."
                )
        return self


class Route(RouteInput):
    id: str
    binding_id: str
    principal_id: str | None
    context_generation: int = Field(default=0, exclude=True)
    execution_verbs: dict[str, frozenset[Verb]] = Field(default_factory=dict)

    def execution_principal(self, channel_id: str, kind: str, sender_id: str | None) -> str | None:
        if self.sender_identities is None:
            return self.principal_id
        users = self.sender_identities.senders.get(channel_id, {})
        if kind in GITHUB_KINDS:
            return next(
                (principal for user, principal in users.items() if user.lower() == (sender_id or "").lower()), None
            )
        return users.get(sender_id or "", self.sender_identities.default_principal_id)

    def delivery_principal(self, delivery: Mapping, sender_id: str | None) -> str | None:
        if not self.enabled or self.binding_id != delivery["binding_id"]:
            return None
        principal = self.execution_principal(delivery["channel_id"], delivery["kind"], sender_id)
        if self.sender_identities is not None and (
            principal != delivery.get("execution_principal_id") or principal not in self.execution_verbs
        ):
            return None
        return principal


async def github_channel_ids(db: QuerySession, workspace_id: str) -> set[str]:
    return set((await db.execute("SELECT id FROM @github_accounts WHERE workspace_id = ?", (workspace_id,))).scalars())


async def lock_routes(db: QuerySession, workspace_id: str) -> None:
    await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 60413))", (workspace_id,))


async def read_routes(db: QuerySession, workspace_id: str) -> list[Route]:
    routes = []
    for row in (
        await db.execute(
            """SELECT route.*, COALESCE(reset.generation, 0) AS context_generation
           FROM @channel_routes route LEFT JOIN @channel_route_context_resets reset ON reset.route_id = route.id
           WHERE route.workspace_id = ? ORDER BY route.name, route.id""",
            (workspace_id,),
        )
    ).mappings():
        config = json.loads(row["sources"])
        routes.append(
            Route(
                id=row["id"],
                binding_id=row["binding_id"],
                principal_id=row["principal_id"],
                name=row["name"],
                agent_id=row["agent_id"],
                enabled=bool(row["enabled"]),
                context_generation=row["context_generation"],
                **config,
            )
        )
    return routes


def select_route(
    routes: list[Route],
    channel_id: str,
    kind: str,
    conversation_id: str,
    *,
    bot_mentioned: bool | None = None,
    sender_id: str | None = None,
) -> Route | None:
    candidates = (
        (source, route)
        for route in routes
        for source in route.sources
        if source.matches(channel_id, kind, conversation_id)
        and route.matches_sender(source, channel_id, kind, sender_id)
    )
    match = max(candidates, key=lambda candidate: candidate[0].specificity, default=None)
    if match is None:
        return None
    source, route = match
    mentions_only = (
        source.mentions_only if route.multiparty_messages is None else route.multiparty_messages == "mentions"
    )
    return route if kind not in MULTIPARTY_KINDS or not mentions_only or bot_mentioned is True else None


def validate_route(route: RouteInput, routes: list[Route], route_id: str, github_channels: set[str]) -> None:
    def sender_scope(rule: RouteInput, channel: str) -> set[str] | None:
        users = rule.sender_ids(channel)
        if rule.sender_identities is not None:
            return None if rule.sender_identities.default_principal_id else set(users or ())
        return None if users is None else set(users)

    def overlaps(left: Source, right: Source, other: RouteInput) -> bool:
        if left.address != right.address:
            return False
        channel = left.channel_id
        left_users, right_users = route.sender_ids(channel), other.sender_ids(channel)
        if channel in github_channels or left.kind in GITHUB_KINDS:
            return left.repository is None or bool(
                {user.lower() for user in left_users or []} & {user.lower() for user in right_users or []}
            )
        channels = {channel}
        if channel == "*":
            for rule in (route, other):
                channels.update(rule.sender_identities.senders if rule.sender_identities else rule.allowed_users)
        for account in channels:
            if account in github_channels:
                continue  # A wildcard source cannot match GitHub events.
            first, second = sender_scope(route, account), sender_scope(other, account)
            if first == set() or second == set():
                continue
            if first is None or second is None or first & second:
                return True
        return False

    if any(overlaps(left, right, route) for left, right in combinations(route.sources, 2)):
        raise ServiceError("conflict", "Remove overlapping sources.")
    for other in routes:
        if other.id != route_id and any(
            overlaps(left, right, other) for left in route.sources for right in other.sources
        ):
            raise ServiceError("conflict", f'A source already belongs to the route "{other.name}".')


async def enqueue(db: QuerySession, workspace_id: str, account_id: str, message: ChannelMessage) -> None:
    if not message.text.strip():
        return
    await lock_routes(db, workspace_id)
    route = select_route(
        await read_routes(db, workspace_id),
        message.channel_id,
        message.kind,
        message.conversation_id,
        bot_mentioned=message.bot_mentioned,
        sender_id=message.sender_id,
    )
    if route is None or not route.enabled:
        return
    principal = route.execution_principal(message.channel_id, message.kind, message.sender_id)
    if principal is None or (route.sender_identities is not None and principal not in route.execution_verbs):
        return
    key = sha256(json.dumps([workspace_id, message.channel_id, account_id, message.id]).encode()).hexdigest()
    match route.thread_policy:
        case "conversation":
            scope = ("conversation", message.channel_id, account_id, message.kind, message.conversation_id)
        case "sender":
            scope = ("sender", message.channel_id, account_id, message.kind, message.conversation_id, message.sender_id)
        case "fixed":
            scope = ("thread", route.fixed_thread_id) if route.fixed_thread_id else ("route", route.binding_id)
        case "message":
            scope = ("message", key)
    execution_principal = principal if route.sender_identities is not None else None
    if execution_principal:
        scope = (*scope, execution_principal)
    await db.execute(
        """INSERT INTO @channel_deliveries
           (id, workspace_id, route_id, binding_id, agent_id, channel_id, account_id, kind, conversation_id,
            message_id, destination, status, mqtt_reply_topic, execution_principal_id)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING""",
        (
            key,
            workspace_id,
            route.id,
            route.binding_id,
            route.agent_id,
            message.channel_id,
            account_id,
            message.kind,
            message.conversation_id,
            message.id,
            json.dumps(scope, ensure_ascii=False, separators=(",", ":")),
            "wake_queued" if route.wake_agent_id else "queued",
            route.mqtt_reply_topic if message.kind == "topic" else None,
            execution_principal,
        ),
    )

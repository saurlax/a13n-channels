"""Workspace execution identity discovery and delegation for channel routes."""

from a13n_service.infra.db import short_session
from a13n_service.infra.errors import ServiceError
from a13n_service.runs.runtime import Runtime
from a13n_service.tenancy.access import principals_for, require_login_session
from a13n_service.tenancy.authorize import Principal, Verb, WorkspaceScope, allowed_verbs
from a13n_service.tenancy.tables import GrantRow, OIDCGrantRow, PrincipalRow
from sqlalchemy import and_, or_, select


def can_delegate(actor: Principal, target: Principal, scope: WorkspaceScope) -> bool:
    verbs = allowed_verbs(target, scope)
    return (
        actor.kind == "user" and actor.confinement is None and {"read", "run"} <= verbs <= allowed_verbs(actor, scope)
    )


async def list_identities(runtime: Runtime, actor: Principal, scope: WorkspaceScope) -> list[dict]:
    async with short_session(runtime.storage) as session:
        membership = (
            select(GrantRow.principal_id)
            .where(
                GrantRow.organization_id == scope.organization_id,
                or_(GrantRow.workspace_id == scope.workspace_id, GrantRow.workspace_id.is_(None)),
            )
            .union_all(
                select(OIDCGrantRow.principal_id).where(
                    OIDCGrantRow.organization_id == scope.organization_id,
                    or_(OIDCGrantRow.workspace_id == scope.workspace_id, OIDCGrantRow.workspace_id.is_(None)),
                )
            )
        )
        rows = (
            await session.execute(
                select(PrincipalRow.id, PrincipalRow.name, PrincipalRow.kind).where(
                    or_(
                        PrincipalRow.id == actor.id,
                        PrincipalRow.home_workspace_id == scope.workspace_id,
                        and_(PrincipalRow.kind == "user", PrincipalRow.id.in_(membership)),
                    )
                )
            )
        ).all()
        resolved = await principals_for(session, runtime.access, ((row.id, scope) for row in rows))
    return [
        {
            "id": row.id,
            "name": row.name,
            "kind": row.kind,
            "can_delegate": isinstance(target := resolved[row.id, scope], Principal)
            and can_delegate(actor, target, scope),
        }
        for row in sorted(rows, key=lambda row: (row.name.casefold(), row.id))
    ]


async def authorize_identities(
    runtime: Runtime, actor: Principal, scope: WorkspaceScope, ids: set[str]
) -> dict[str, frozenset[Verb]]:
    require_login_session(actor)
    async with short_session(runtime.storage) as session:
        resolved = await principals_for(session, runtime.access, ((identity, scope) for identity in ids))
    ceilings = {}
    for target in resolved.values():
        if not isinstance(target, Principal) or not can_delegate(actor, target, scope):
            raise ServiceError(
                "forbidden",
                "Each execution identity needs read and run permissions within your workspace permissions.",
                {"field": "sender_identities"},
            )
        ceilings[target.id] = allowed_verbs(target, scope)
    return ceilings

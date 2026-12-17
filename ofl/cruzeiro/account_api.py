"""Account HTTP routes over transactional admission and key lifecycle functions."""

from datetime import timedelta
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from . import (
    accounts,
    admission,
    followed_series,
    invites,
    keys,
    owner_operations,
    saved_comparisons,
)
from .account_auth import AccountSession, account_session
from .pagination import AccountCursor, decode_account_cursor, encode_account_cursor
from .problems import Problem
from .queries import acquire_version, require_series
from .snapshot_contract import Identifier

router = APIRouter(prefix="/account-api", include_in_schema=False)
Session = Annotated[AccountSession, Depends(account_session)]


class KeyBody(keys.KeyRequest):
    """Reject unknown fields in a key creation request."""

    model_config = ConfigDict(extra="forbid")


class AccessBody(admission.AccessRequest):
    """Reject unknown fields in an access request."""

    model_config = ConfigDict(extra="forbid")


class InviteBody(invites.InviteRequest):
    """Reject unknown fields in an invitation request."""

    model_config = ConfigDict(extra="forbid")


class LimitsBody(keys.KeyLimits):
    """Require all three typed quotas and reject unknown fields."""

    model_config = ConfigDict(extra="forbid")


class RotationBody(BaseModel):
    """Validate a bounded rotation overlap in hours."""

    model_config = ConfigDict(extra="forbid", strict=True)
    overlap_hours: int = Field(default=24, ge=0, le=168)


class AcceptanceBody(BaseModel):
    """Keep the submitted invitation credential masked in validation errors."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    credential: SecretStr = Field(min_length=1, max_length=1024)


class DecisionBody(BaseModel):
    """Allow an empty decision object without a role or arbitrary stored detail."""

    model_config = ConfigDict(extra="forbid")


class UserBody(BaseModel):
    """Validate an owner's supported account transition."""

    model_config = ConfigDict(extra="forbid")
    role: accounts.Role
    status: Literal["active", "suspended"]


class PageParameters:
    """Parse bounded page sizes and signed keyset tokens at the HTTP boundary."""

    def __init__(
        self,
        limit: Annotated[int, Query(ge=1, le=10000)] = 1000,
        cursor: Annotated[str | None, Query(max_length=4096)] = None,
    ):
        self.limit = limit
        self.cursor = cursor


Page = Annotated[PageParameters, Depends()]


def _page(request: Request, session: AccountSession, parameters: PageParameters, operation):
    secret = request.app.state.settings.key_pepper.get_secret_value().encode()
    route = request.scope["path"]
    position = None
    if parameters.cursor is not None:
        position = decode_account_cursor(
            parameters.cursor, session.person.id, route, parameters.limit, secret
        )
    page = operation(session.connection, session.person.id, cursor=position, limit=parameters.limit)
    continuation = None
    if page.next_cursor is not None:
        continuation = encode_account_cursor(
            AccountCursor(
                actor=session.person.id,
                route=route,
                limit=parameters.limit,
                position=page.next_cursor,
            ),
            secret,
        )
    return {
        "items": [
            item.model_dump(mode="json", exclude={"keycloak_subject"}) for item in page.items
        ],
        "next_cursor": continuation,
    }


def _issued(issued, field: str):
    return {
        field: getattr(issued, field).model_dump(mode="json"),
        "credential": issued.credential.get_secret_value(),
    }


@router.get("/me")
def me(session: Session):
    """Expose the caller's account and latest admission decision."""
    result = session.person.model_dump(mode="json", exclude={"keycloak_subject"})
    row = session.connection.execute(
        "SELECT status, CASE WHEN status = 'refused' THEN decided_at + interval '30 days' END, created_at "
        "FROM access_requests WHERE user_id = %s ORDER BY created_at DESC, id DESC LIMIT 1",
        (session.person.id,),
    ).fetchone()
    # A wait carried over from a deleted account says nothing about someone an invite has since admitted.
    wait = (
        admission.refusal_wait(session.connection, session.person.id)
        if session.person.status != "active"
        else None
    )
    if wait:
        result["access_request"] = {
            "state": "refused",
            "can_request_at": wait,
            "requested_at": row[2] if row else None,
        }
    elif row:
        result["access_request"] = {
            "state": row[0],
            "can_request_at": row[1],
            "requested_at": row[2],
        }
    return result


@router.delete("/me", status_code=204)
def delete_me(session: Session, body: DecisionBody | None = None):
    """Erase the caller's account in the same transaction as its audit event."""
    accounts.delete_account(session.connection, session.person.id, request_id=session.request_id)
    return Response(status_code=204)


@router.post("/access-requests", status_code=201)
def request_access(body: AccessBody, session: Session):
    """Submit one verified-email application subject to pending and cooldown rules."""
    identifier = admission.request_access(
        session.connection,
        session.person.id,
        session.identity,
        body,
        request_id=session.request_id,
    )
    return {"id": identifier}


@router.post("/invites/accept", status_code=204)
def accept_invite(body: AcceptanceBody, session: Session, request: Request):
    """Consume an invitation once for the verified identity."""
    invites.accept_invite(
        session.connection,
        session.person.id,
        session.identity,
        body.credential.get_secret_value(),
        request.app.state.settings,
        request_id=session.request_id,
    )
    return Response(status_code=204)


@router.post("/invites/preview")
def preview_invite(body: AcceptanceBody, session: Session, request: Request):
    """Show a signed-in invitee who invited them and until when, without using the invitation."""
    return invites.preview_invite(
        session.connection,
        session.person.id,
        session.identity,
        body.credential.get_secret_value(),
        request.app.state.settings,
    ).model_dump(mode="json")


@router.get("/keys")
def list_keys(request: Request, session: Session, page: Page):
    """List only the caller's safe key metadata in creation order."""
    return _page(request, session, page, keys.list_keys)


@router.post("/keys", status_code=201)
def create_key(body: KeyBody, request: Request, session: Session):
    """Return a newly issued key credential exactly once."""
    issued = keys.create(
        session.connection,
        session.person.id,
        body,
        request.app.state.settings,
        request_id=session.request_id,
    )
    return _issued(issued, "key")


@router.post("/keys/{identifier}/rotate", status_code=201)
def rotate_key(
    identifier: str, request: Request, session: Session, body: RotationBody | None = None
):
    """Replace the caller's key and reveal only the new credential."""
    issued = keys.rotate(
        session.connection,
        session.person.id,
        identifier,
        request.app.state.settings,
        request_id=session.request_id,
        overlap=timedelta(hours=(body or RotationBody()).overlap_hours),
    )
    return _issued(issued, "key")


@router.delete("/keys/{identifier}", status_code=204)
def revoke_key(identifier: str, session: Session, body: DecisionBody | None = None):
    """Revoke a caller's own key without exposing another person's metadata."""
    row = session.connection.execute(
        "SELECT id FROM api_keys WHERE id = %s AND user_id = %s", (identifier, session.person.id)
    ).fetchone()
    if row is None or not keys.revoke(
        session.connection, session.person.id, identifier, request_id=session.request_id
    ):
        raise Problem(404, "not_found", "Key unavailable")
    return Response(status_code=204)


@router.get("/admin/access-requests")
def list_requests(request: Request, session: Session, page: Page):
    """Read pending applications as an active owner."""
    return _page(request, session, page, admission.list_requests)


@router.post("/admin/access-requests/{identifier}/approve", status_code=204)
def approve_request(identifier: UUID, session: Session, body: DecisionBody | None = None):
    """Approve a pending application exactly once."""
    admission.decide_request(
        session.connection,
        session.person.id,
        identifier,
        approve=True,
        request_id=session.request_id,
    )
    return Response(status_code=204)


@router.post("/admin/access-requests/{identifier}/refuse", status_code=204)
def refuse_request(identifier: UUID, session: Session, body: DecisionBody | None = None):
    """Refuse a pending application exactly once."""
    admission.decide_request(
        session.connection,
        session.person.id,
        identifier,
        approve=False,
        request_id=session.request_id,
    )
    return Response(status_code=204)


@router.get("/admin/invites")
def list_invites(request: Request, session: Session, page: Page):
    """Read invitation metadata without any reusable credential."""
    return _page(request, session, page, invites.list_invites)


@router.post("/admin/invites", status_code=201)
def create_invite(body: InviteBody, request: Request, session: Session):
    """Issue an invitation and reveal its secret in this response only."""
    issued = invites.create_invite(
        session.connection,
        session.person.id,
        body,
        request.app.state.settings,
        request_id=session.request_id,
    )
    return _issued(issued, "invite")


@router.delete("/admin/invites/{identifier}", status_code=204)
def revoke_invite(identifier: UUID, session: Session, body: DecisionBody | None = None):
    """Revoke an invitation as an active owner."""
    invites.revoke_invite(
        session.connection, session.person.id, identifier, request_id=session.request_id
    )
    return Response(status_code=204)


@router.get("/admin/users")
def list_users(request: Request, session: Session, page: Page):
    """Read account metadata as an active owner."""
    return _page(request, session, page, accounts.list_users)


@router.patch("/admin/users/{identifier}")
def change_user(identifier: UUID, body: UserBody, session: Session):
    """Change role and status while preserving the last active owner."""
    account = accounts.change_user(
        session.connection,
        session.person.id,
        identifier,
        role=body.role,
        status=body.status,
        request_id=session.request_id,
    )
    return account.model_dump(mode="json", exclude={"keycloak_subject"})


@router.get("/admin/keys")
def list_owner_keys(request: Request, session: Session, page: Page):
    """Read all holders' key metadata as an active owner."""
    return _page(request, session, page, owner_operations.list_owner_keys)


@router.patch("/admin/keys/{identifier}")
def change_key_limits(identifier: str, body: LimitsBody, session: Session):
    """Change the three quotas on a usable key as an active owner."""
    return owner_operations.change_limits(
        session.connection, session.person.id, identifier, body, request_id=session.request_id
    )


@router.delete("/admin/keys/{identifier}", status_code=204)
def revoke_owner_key(identifier: str, session: Session, body: DecisionBody | None = None):
    """Revoke any key as an active owner."""
    if not keys.revoke(
        session.connection, session.person.id, identifier, request_id=session.request_id
    ):
        raise Problem(404, "not_found", "Key unavailable")
    return Response(status_code=204)


@router.get("/admin/audit")
def list_audit(request: Request, session: Session, page: Page):
    """Read audit history newest first as an active owner."""
    return _page(request, session, page, owner_operations.list_audit)


@router.get("/followed-series")
def list_followed_series(request: Request, session: Session, page: Page):
    """List the caller's followed series in creation order."""
    return _page(request, session, page, followed_series.list_followed)


@router.post("/followed-series", status_code=201)
def follow_series(body: followed_series.FollowRequest, request: Request, session: Session):
    """Follow a visible catalog series without sending notifications."""
    require_series(acquire_version(request), body.series)
    return followed_series.add(session.connection, session.person.id, body)


@router.delete("/followed-series/{series}", status_code=204)
def unfollow_series(series: Identifier, session: Session):
    """Remove the caller's followed series independently of the current catalog."""
    followed_series.remove(session.connection, session.person.id, series)
    return Response(status_code=204)


@router.get("/saved-comparisons")
def list_saved_comparisons(request: Request, session: Session, page: Page):
    """List the caller's saved definitions in creation order."""
    return _page(request, session, page, saved_comparisons.list_saved)


@router.post("/saved-comparisons", status_code=201)
def save_comparison(body: saved_comparisons.ComparisonRequest, request: Request, session: Session):
    """Save a comparison only when every series is in the loaded public catalog."""
    version = acquire_version(request)
    for series in body.series:
        require_series(version, series)
    return saved_comparisons.add(session.connection, session.person.id, body)


@router.delete("/saved-comparisons/{identifier}", status_code=204)
def remove_comparison(identifier: UUID, session: Session):
    """Remove a caller-owned saved comparison."""
    saved_comparisons.remove(session.connection, session.person.id, identifier)
    return Response(status_code=204)

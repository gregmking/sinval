"""The example API. Each write emits its hint in the same transaction, so a hint exists exactly
when the change committed; each response carries the epoch of the data it returns."""

import json
from contextlib import contextmanager
from dataclasses import dataclass

from django.db import connection, transaction
from rest_framework.authentication import BaseAuthentication
from rest_framework.decorators import api_view, permission_classes
from rest_framework.exceptions import NotFound, PermissionDenied
from rest_framework.permissions import AllowAny
from rest_framework.response import Response

TENANT = "acme"


@dataclass
class DemoUser:
    id: str
    is_authenticated: bool = True


class DemoUserAuthentication(BaseAuthentication):
    """Demo only: trusts an `x-demo-user` header. A real app uses its session or token here."""

    def authenticate(self, request):
        user = request.headers.get("x-demo-user")
        return (DemoUser(user), None) if user else None

    def authenticate_header(self, request):
        return "Demo"


@contextmanager
def snapshot_transaction(response_headers):
    """A REPEATABLE READ transaction whose epoch is put in `response_headers` before it commits.

    sinval_epoch() is NULL under READ COMMITTED, where no single snapshot describes the data; the
    response is then unfenced rather than fenced wrongly.
    """
    with transaction.atomic(), connection.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        yield cur
        cur.execute("SELECT sinval_epoch()")
        epoch = cur.fetchone()[0]
        if epoch is not None:
            response_headers["X-Sinval-Epoch"] = epoch


def require_member(cur, user_id, project_id):
    cur.execute(
        "SELECT 1 FROM project_members WHERE tenant_id = %s AND user_id = %s AND project_id = %s",
        [TENANT, user_id, project_id],
    )
    if cur.fetchone() is None:
        raise PermissionDenied()


@api_view(["GET"])
@permission_classes([AllowAny])
def whoami(request):
    """Forward auth for @sinvaljs/standalone (SINVAL_AUTH_MODE=forward): who is this request?"""
    if request.user is None:
        return Response(status=401)
    return Response({"tenantId": TENANT, "principalId": request.user.id})


@api_view(["GET"])
def list_tasks(request, project_id):
    headers = {}
    with snapshot_transaction(headers) as cur:
        require_member(cur, request.user.id, project_id)
        cur.execute(
            "SELECT id::text, title, done FROM tasks"
            " WHERE tenant_id = %s AND project_id = %s ORDER BY title",
            [TENANT, project_id],
        )
        tasks = [{"id": i, "title": t, "done": d} for i, t, d in cur.fetchall()]
    return Response(tasks, headers=headers)


@api_view(["POST"])
def mark_done(request, task_id):
    headers = {}
    with snapshot_transaction(headers) as cur:
        cur.execute(
            """UPDATE tasks t SET done = true
               WHERE t.id = %s AND t.tenant_id = %s
                 AND EXISTS (SELECT 1 FROM project_members m
                             WHERE m.tenant_id = t.tenant_id AND m.user_id = %s
                               AND m.project_id = t.project_id)
               RETURNING t.project_id::text""",
            [task_id, TENANT, request.user.id],
        )
        row = cur.fetchone()
        if row is None:
            raise NotFound()
        # The hint commits with the update, or not at all.
        cur.execute(
            "SELECT sinval_emit_hint(%s, 'project', %s::jsonb, 'task.changed', %s,"
            " notify_channel => 'sinval_wake')",
            [TENANT, json.dumps({"projectId": row[0]}), str(task_id)],
        )
    return Response({"id": str(task_id), "done": True}, headers=headers)


@api_view(["POST"])
def remove_member(request, project_id, user_id):
    with transaction.atomic(), connection.cursor() as cur:
        require_member(cur, request.user.id, project_id)
        cur.execute(
            "DELETE FROM project_members"
            " WHERE tenant_id = %s AND user_id = %s AND project_id = %s",
            [TENANT, user_id, project_id],
        )
        # Ends the user's open streams on this scope; the standalone service's authorization
        # function refuses them from now on.
        cur.execute(
            "SELECT sinval_emit_revocation(%s, %s,"
            " sinval_scope_key('project', jsonb_build_object('projectId', %s::text)),"
            " notify_channel => 'sinval_wake')",
            [TENANT, user_id, str(project_id)],
        )
    return Response({"removed": user_id})

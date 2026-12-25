"""Public API-only schema with bearer authentication and concrete route examples."""

from fastapi.openapi.utils import get_openapi

from ofl.attribution import ODBL_URL, SHARE_ALIKE, attribution

DATA_TERMS = (
    f"Series, observations and tables carry an `attribution` with their source and reuse condition. For data under the "
    f"[Open Database License (ODbL)]({ODBL_URL}): {SHARE_ALIKE} Where `license` is null, no open licence was confirmed."
)
EXAMPLE_ATTRIBUTION = attribution("bacen_sgs", "selic").model_dump()

EXAMPLES = {
    "/api/v1/series": {
        "snapshot_id": "release",
        "series": [{"key": "selic", "available": True, "attribution": EXAMPLE_ATTRIBUTION}],
    },
    "/api/v1/series/{key}": {
        "snapshot_id": "release",
        "key": "selic",
        "last_date": "2026-12-10",
        "expected_back_by": None,
        "freshness_limit_days": 7,
        "available": True,
        "attribution": EXAMPLE_ATTRIBUTION,
    },
    "/api/v1/series/{key}/observations": {
        "snapshot_id": "release",
        "observations": [{"date": "2026-12-10", "value": None}],
        "next_cursor": None,
        "attribution": EXAMPLE_ATTRIBUTION,
    },
    "/api/v1/tables": {
        "snapshot_id": "release",
        "tables": [
            {
                "name": "mart_macro_dashboard",
                "available": True,
                "attribution": [EXAMPLE_ATTRIBUTION],
            }
        ],
    },
    "/api/v1/tables/{name}/file": "Parquet binary bytes",
    "/api/v1/status": {
        "snapshot_id": "release",
        "age_seconds": 60,
        "last_refresh_result": "success",
        "scopes": ["catalog:read"],
        "limits": {"minute": 60, "day": 10000, "files_hour": 30},
        "expires_at": "2027-12-10T00:00:00Z",
    },
}


ERROR_CODES = {
    400: "invalid_request",
    401: "unauthorized",
    403: "insufficient_scope",
    404: "not_found",
    405: "method_not_allowed",
    409: "snapshot_changed",
    429: "rate_limited",
    500: "internal_error",
    503: "database_unavailable",
}


def public_schema(app):
    """Describe only versioned data routes, never admission or health endpoints."""
    schema = get_openapi(
        title=app.title, version="1.0.0", description=DATA_TERMS, routes=app.routes
    )
    schema.setdefault("components", {})["securitySchemes"] = {
        "BearerKey": {"type": "http", "scheme": "bearer", "bearerFormat": "cz_dev_<id>_<secret>"}
    }
    schema["components"]["schemas"]["Problem"] = {
        "type": "object",
        "required": ["type", "title", "status", "code", "detail", "request_id"],
        "properties": {
            "type": {"type": "string"},
            "title": {"type": "string"},
            "status": {"type": "integer"},
            "code": {"type": "string"},
            "detail": {"type": "string"},
            "request_id": {"type": "string", "format": "uuid"},
        },
    }
    for path, operations in schema["paths"].items():
        for operation in operations.values():
            operation["security"] = [{"BearerKey": []}]
            operation.setdefault("parameters", []).append(
                {
                    "name": "If-None-Match",
                    "in": "header",
                    "required": False,
                    "schema": {"type": "string"},
                    "description": "Strong representation ETag; checked after authentication and quota counting",
                }
            )
            for parameter in operation["parameters"]:
                if parameter["name"] in {"from", "to"}:
                    parameter["description"] = "Inclusive observation date (ISO 8601)"
                if parameter["name"] == "cursor":
                    parameter["description"] = (
                        "Opaque continuation. Keep series, bond, dates, format and limit unchanged. Restart after 409 snapshot_changed."
                    )
            responses = operation["responses"]
            responses.pop("422", None)
            for status, code in ERROR_CODES.items():
                responses[str(status)] = {
                    "description": code,
                    "content": {
                        "application/problem+json": {
                            "schema": {"$ref": "#/components/schemas/Problem"},
                            "example": {
                                "type": "about:blank",
                                "title": code,
                                "status": status,
                                "code": code,
                                "detail": "Request cannot be served",
                                "request_id": "66bc781b-396c-446c-a960-5ed710dfcd65",
                            },
                        }
                    },
                }
            responses["429"]["headers"] = {
                "Retry-After": {
                    "description": "Seconds until an enforced window resets",
                    "schema": {"type": "integer"},
                }
            }
            responses["200"]["headers"] = {
                name: {"schema": {"type": "string"}, "description": description}
                for name, description in {
                    "ETag": "Representation validator",
                    "RateLimit": "Remaining allowance and reset for enforced windows",
                    "RateLimit-Policy": "Quota and duration of enforced windows",
                }.items()
            }
            responses["304"] = {
                "description": "Representation unchanged after authentication and counting"
            }
            media_type = (
                "application/vnd.apache.parquet" if path.endswith("/file") else "application/json"
            )
            responses["200"]["content"] = {media_type: {"example": EXAMPLES[path]}}
            if path.endswith("/file"):
                responses["200"]["content"][media_type] = {
                    "schema": {"type": "string", "format": "binary"}
                }
            if path.endswith("/observations"):
                operation["description"] = (
                    "The tesouro_direto series requires a bond key from its catalog entry "
                    "(400 bond_required). Its values are indicative sell yields in percent per year. "
                    "An unknown bond returns 404 not_found. A date range without rows returns an empty page."
                )
                responses["200"]["headers"]["X-Next-Cursor"] = {
                    "description": "Opaque continuation for the next JSON or CSV page; absent on the final page",
                    "schema": {"type": "string"},
                }
                responses["200"]["content"]["text/csv"] = {
                    "example": "date,value\r\n2026-12-10,\r\n"
                }
    return schema

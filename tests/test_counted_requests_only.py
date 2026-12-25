"""Collectors may reach the network only through the counted client in ``ofl/platform/http.py``."""

import ast
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
COLLECTOR_PACKAGES = ["ofl/ingestion", "ofl/documents"]

# Modules that open their own connections. Importing one is enough to be refused.
NETWORK_MODULES = {
    "aiohttp",
    "http.client",
    "httpx",
    "urllib.request",
    "urllib3",
    "websockets",
    "yfinance",
}
# yfinance opens its own connections and cannot be given the counted session.
ALLOWED_NETWORK_IMPORTS = {("ofl/ingestion/yahoo.py", "yfinance")}
# What a collector may still name in requests: the errors it catches and the types it annotates.
ALLOWED_REQUESTS_NAMES = {
    "ConnectionError",
    "HTTPError",
    "PreparedRequest",
    "RequestException",
    "Response",
    "Timeout",
}


def _imported_modules(node):
    """Full dotted names that an import statement can bind, ``from a import b`` as ``a`` and ``a.b``."""
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
        return [node.module, *(f"{node.module}.{alias.name}" for alias in node.names)]
    return []


def _network_module(dotted_name):
    """The refused module that ``dotted_name`` is or belongs to, if any."""
    return next(
        (module for module in NETWORK_MODULES if f"{dotted_name}.".startswith(f"{module}.")), None
    )


def _refused_requests_names(tree):
    """Uses of ``requests`` other than the allowed names, under any alias."""
    aliases = set()
    refused = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            aliases.update(a.asname or a.name for a in node.names if a.name == "requests")
            refused.extend(a.name for a in node.names if a.name.startswith("requests."))
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "requests":
            refused.extend(a.name for a in node.names if a.name not in ALLOWED_REQUESTS_NAMES)

    allowed_uses = {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr in ALLOWED_REQUESTS_NAMES
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in aliases and id(node) not in allowed_uses:
            refused.append(f"{node.id} on line {node.lineno}")
    return refused


def uncounted_network_uses(source, path):
    """What in ``source`` could send a request that nobody counts."""
    tree = ast.parse(source)
    modules = {
        _network_module(name) for node in ast.walk(tree) for name in _imported_modules(node)
    }
    refused = [
        module for module in modules if module and (path, module) not in ALLOWED_NETWORK_IMPORTS
    ]
    return refused + _refused_requests_names(tree)


def _collector_files():
    return [
        file.relative_to(REPO_ROOT).as_posix()
        for package in COLLECTOR_PACKAGES
        for file in sorted((REPO_ROOT / package).rglob("*.py"))
    ]


@pytest.mark.parametrize("path", _collector_files())
def test_collectors_send_every_request_through_the_counted_client(path):
    source = (REPO_ROOT / path).read_text(encoding="utf-8")
    found = uncounted_network_uses(source, path)
    assert not found, f"{path}: use ofl.platform.http instead of {found}"


@pytest.mark.parametrize(
    "source",
    [
        "import requests\nrequests.get('u')",
        "import requests as r\nr.post('u')",
        "import requests\nrequests.request('GET', 'u')",
        "import requests\nrequests.Session()",
        "import requests\nclient = requests\nclient.get('u')",
        "import requests.sessions",
        "from requests import get",
        "from requests.sessions import Session",
        "import httpx",
        "from httpx import Client",
        "import urllib.request",
        "from urllib import request",
        "from urllib.request import urlopen",
        "def fetch():\n    import yfinance",
    ],
)
def test_the_check_refuses_every_way_around_the_client(source):
    assert uncounted_network_uses(source, "ofl/ingestion/new_source.py")


@pytest.mark.parametrize(
    "source",
    [
        "import requests\ntry:\n    pass\nexcept requests.RequestException:\n    pass",
        "import requests\ndef read(answer: requests.Response): ...",
        "from requests import HTTPError",
        "from urllib.parse import quote\nfrom urllib.robotparser import RobotFileParser",
        "from ofl.platform import http\nhttp.get('u')",
    ],
)
def test_the_check_accepts_error_and_type_names(source):
    assert not uncounted_network_uses(source, "ofl/ingestion/new_source.py")


def test_yfinance_is_accepted_only_in_the_yahoo_collector():
    assert not uncounted_network_uses("import yfinance as yf", "ofl/ingestion/yahoo.py")
    assert uncounted_network_uses("import yfinance as yf", "ofl/ingestion/b3.py")

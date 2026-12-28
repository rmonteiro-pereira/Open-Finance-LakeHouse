"""The second try of a B3 collection: only when the cluster refused its pod, and so B3 was never asked.

The real operator and the real Kubernetes client talk to a small server that answers as the cluster does. In it, creating a
pod is what asks B3, because the collection runs in the pod and nowhere else. The test also keeps every address that the
Airflow side connects to.
"""

import importlib
import json
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import pytest

pytest.importorskip("airflow.providers.cncf.kubernetes")

from airflow.exceptions import AirflowException
from kubernetes.client import ApiClient, Configuration, CoreV1Api
from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import HTTPError

DAGS_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "airflow" / "dags"
PODS = "/api/v1/namespaces/ofl/pods"
LOST = "lost"
QUOTA = 'pods "x" is forbidden: exceeded quota: capacity, requested: limits.memory=5Gi, used: limits.memory=21760Mi, limited: limits.memory=22016Mi'
NO_RIGHT = 'pods is forbidden: User "x" cannot create resource "pods" in API group "" in the namespace "ofl"'


class Cluster(ThreadingHTTPServer):
    """Answers each creation with the next item of `answers`: a refusal, None to take the pod, or LOST.

    With LOST the pod is created, but the connection ends before the answer.
    """

    def __init__(self, answers, last_phase="Succeeded"):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.answers = list(answers)
        self.last_phase = last_phase
        self.creations = 0
        self.asked_b3 = []
        self.pod = None


class _Handler(BaseHTTPRequestHandler):
    def _answer(self, code, body):
        content = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def do_POST(self):
        cluster = self.server
        pod = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        cluster.creations += 1
        refusal = cluster.answers.pop(0)
        if refusal == LOST:
            cluster.asked_b3.append(pod["spec"]["containers"][0]["args"])
            self.close_connection = True
            return
        if refusal:
            code, message = refusal
            self._answer(
                code, {"kind": "Status", "status": "Failure", "message": message, "code": code}
            )
            return
        cluster.asked_b3.append(pod["spec"]["containers"][0]["args"])
        terminated = {"terminated": {"exitCode": 0 if cluster.last_phase == "Succeeded" else 1}}
        status = {
            "name": "base",
            "image": "x",
            "imageID": "x",
            "ready": False,
            "restartCount": 0,
            "state": terminated,
        }
        cluster.pod = pod | {"status": {"phase": cluster.last_phase, "containerStatuses": [status]}}
        self._answer(201, cluster.pod)

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == PODS:
            self._answer(
                200, {"kind": "PodList", "items": [self.server.pod] if self.server.pod else []}
            )
        elif path.endswith("/log"):
            self._answer(200, "")
        else:
            self._answer(200, self.server.pod)

    def do_PATCH(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self._answer(200, self.server.pod)

    def do_DELETE(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self._answer(200, self.server.pod)

    def log_message(self, *_args):
        return


@pytest.fixture
def dags(monkeypatch):
    monkeypatch.setenv("OFL_NAMESPACE", "ofl")
    monkeypatch.syspath_prepend(str(DAGS_DIR))
    for name in ("ofl_dags", "_quota_wait"):
        sys.modules.pop(name, None)
    return importlib.import_module("ofl_dags")


@pytest.fixture
def collect(dags, monkeypatch):
    """Run B3's yearly collection against a cluster. Returns what was asked of B3 when each wait began, and the addresses used."""
    addresses = set()
    connect = socket.socket.connect

    def note_address(self, address):
        addresses.add(address)
        return connect(self, address)

    def run(cluster, stopped_while_waiting=False):
        waits = []
        threading.Thread(target=cluster.serve_forever, daemon=True).start()
        monkeypatch.setattr(socket.socket, "connect", note_address)
        task = dags.ofl_ingest_b3_cotahist.get_task("ingest_b3_cotahist")

        def wait(seconds):
            waits.append((seconds, len(cluster.asked_b3)))
            if stopped_while_waiting:
                task.on_kill()

        # Only this module's clock: the provider and the client keep theirs.
        monkeypatch.setattr(sys.modules["_quota_wait"], "time", SimpleNamespace(sleep=wait))
        task.__dict__["client"] = CoreV1Api(
            ApiClient(Configuration(host=f"http://127.0.0.1:{cluster.server_port}"))
        )
        task.__dict__["hook"] = SimpleNamespace(is_in_cluster=True)
        ti = MagicMock(dag_id="d", task_id="t", run_id="r", try_number=1, map_index=-1)
        try:
            task.execute_sync({"ti": ti, "run_id": "r", "dag": task.dag})
        finally:
            cluster.shutdown()
            assert addresses <= {("127.0.0.1", cluster.server_port)}
        return waits

    return run


def test_b3_is_asked_once_when_the_first_pod_had_no_room(collect):
    cluster = Cluster([(403, QUOTA), None])
    assert collect(cluster) == [(600, 0)]
    assert cluster.asked_b3 == [["ingest", "--series", "b3_cotahist"]]


def test_b3_is_never_asked_when_the_pod_has_no_room_twice(collect):
    cluster = Cluster([(403, QUOTA), (403, QUOTA)])
    with pytest.raises(ApiException):
        collect(cluster)
    assert (cluster.creations, cluster.asked_b3) == (2, [])


@pytest.mark.parametrize(
    "answer", [(403, NO_RIGHT), (500, "etcdserver: request timed out"), (504, "exceeded quota")]
)
def test_any_other_answer_of_the_cluster_ends_the_task(collect, answer):
    cluster = Cluster([answer])
    with pytest.raises(ApiException):
        collect(cluster)
    assert cluster.creations == 1


def test_a_collection_that_failed_after_it_began_is_not_repeated(collect):
    cluster = Cluster([None], last_phase="Failed")
    with pytest.raises(AirflowException):
        collect(cluster)
    assert (cluster.creations, len(cluster.asked_b3)) == (1, 1)


def test_a_task_stopped_while_it_waits_does_not_ask_b3(collect):
    cluster = Cluster([(403, QUOTA), None])
    with pytest.raises(AirflowException, match="stopped"):
        collect(cluster, stopped_while_waiting=True)
    assert (cluster.creations, cluster.asked_b3) == (1, [])


def test_a_creation_without_an_answer_is_not_repeated(collect):
    cluster = Cluster([LOST, None])
    with pytest.raises(HTTPError):
        collect(cluster)
    assert (cluster.creations, len(cluster.asked_b3)) == (1, 1)

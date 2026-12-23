"""Prove that a public address refuses the files that only the site may show; exit 1 when it does not.

    uv run python tools/check_private_slices.py ADDRESS RUN_ID

ADDRESS is what anyone can open, up to and without `/snapshots`. RUN_ID is a snapshot that is served there.
The check only reads: it asks for the first bytes of a few files and prints no content.

An answer of "not found" is not a refusal by itself, because a file that was not uploaded yet gives it too.
So each private file has to answer in another way than names that nobody protects and that do not exist,
while an open file of the same snapshot is served. The private files do not have to exist, so the check can
run before the first publication that carries them. A proxy that lets only listed files through refuses the names
that do not exist too, so this check cannot prove it.
"""

import argparse
import json
import re
import sys
from dataclasses import dataclass
from urllib.error import HTTPError
from urllib.parse import unquote
from urllib.request import Request, urlopen

from ofl.publish import SCREEN_ONLY_SLICES

NEVER_PUBLISHED = ("mart_never_published", "mart_never_published_again")
CHANGING_ANSWERS = (
    "this address answers missing files differently each time, so nothing can be proved"
)
PARQUET_START = b"PAR1"
TIMEOUT_SECONDS = 30
LARGEST_ERROR_BYTES = 4096
FIRST_ERROR_STATUS = 400
TOO_MANY_REQUESTS = 429
FIRST_SERVER_ERROR = 500


class CheckError(RuntimeError):
    """The address did not answer in a way that allows a verdict."""


@dataclass(frozen=True)
class Answer:
    """What an address said about a file. Two answers are equal when nothing but the name of the file differs."""

    status: int
    content_type: str = ""
    error: str = ""

    @property
    def is_served(self) -> bool:
        return self.status < FIRST_ERROR_STATUS

    @property
    def is_passing_failure(self) -> bool:
        return self.status == TOO_MANY_REQUESTS or self.status >= FIRST_SERVER_ERROR


def _open(url: str, headers: dict[str, str] | None = None):
    return urlopen(Request(url, headers=headers or {}), timeout=TIMEOUT_SECONDS)


def _error_text(body: bytes, name: str) -> str:
    """The error code of an object store, or the text of the page without the name that was asked for."""
    text = body.decode("utf-8", "replace")
    code = re.search(r"<Code>(.*?)</Code>", text)
    return code.group(1) if code else text.replace(name, "").replace(unquote(name), "")


def ask(marts_url: str, name: str) -> Answer:
    """Ask for the first bytes of a mart's file. The bytes themselves are not kept."""
    try:
        with _open(f"{marts_url}/{name}.parquet", {"Range": "bytes=0-3"}) as response:
            return Answer(response.status)
    except HTTPError as refusal:
        content_type = refusal.headers.get("Content-Type", "")
        body = refusal.read(LARGEST_ERROR_BYTES)
        return Answer(refusal.code, content_type, _error_text(body, name))
    except OSError as failure:
        raise CheckError(f"{name}: no answer ({failure})") from failure


def open_file_problem(address: str, run_id: str) -> str | None:
    """Why an open file of the snapshot is not served as it should be, or nothing."""
    try:
        with _open(f"{address}/snapshots/{run_id}/manifest.json") as response:
            marts = json.load(response)["marts"]
        mart = next((mart for mart in marts if mart["download"]), None)
        if mart is None:
            return "the snapshot has no open file to compare with"
        with _open(f"{address}/{mart['path']}", {"Range": "bytes=0-3"}) as response:
            start = response.read(len(PARQUET_START))
    except (OSError, ValueError, KeyError) as failure:
        return f"an open file of the snapshot could not be read ({failure})"
    return (
        None if start == PARQUET_START else f"{mart['name']}: the open file is not a Parquet file"
    )


def private_file_problem(name: str, answer: Answer, missing: Answer) -> str | None:
    """Why the answer about a private file is not a refusal, or nothing."""
    if answer.is_served:
        return f"{name}: SERVED with status {answer.status}"
    if answer.is_passing_failure:
        return f"{name}: status {answer.status} is a failure of the moment and not a refusal"
    if answer == missing:
        return (
            f"{name}: answers {answer.status} like a file that does not exist, which proves nothing: "
            "make the proxy refuse this name with an answer of its own, before the store"
        )
    return None


def spellings(name: str) -> tuple[str, str]:
    """The name as published, and with its underscores escaped, which a rule on the plain text would let through."""
    return name, name.replace("_", "%5F")


def missing_answers(marts_url: str) -> list[Answer]:
    """The answers about two names that nobody published, each in both spellings."""
    return [ask(marts_url, spelling) for name in NEVER_PUBLISHED for spelling in spellings(name)]


def problems(address: str, run_id: str) -> list[str]:
    """Everything that keeps the address from being proved safe. An empty list is the proof."""
    marts_url = f"{address}/snapshots/{run_id}/marts"
    missing, *others = missing_answers(marts_url)
    if any(other != missing for other in others):
        return [CHANGING_ANSWERS]
    if missing.is_served or missing.is_passing_failure:
        return [f"a name that does not exist answers {missing.status}, so no answer means anything"]
    private = [
        private_file_problem(spelling, ask(marts_url, spelling), missing)
        for name in SCREEN_ONLY_SLICES
        for spelling in spellings(name)
    ]
    # An answer that follows the clock can be the same at first and differ from the private ones only for being older.
    has_changed = any(later != missing for later in missing_answers(marts_url))
    found = [
        CHANGING_ANSWERS if has_changed else None,
        open_file_problem(address, run_id),
        *private,
    ]
    return [problem for problem in found if problem]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("address", help="the public address, for example https://data.example.org")
    parser.add_argument("run_id", help="a snapshot that the address serves")
    args = parser.parse_args(argv)
    try:
        found = problems(args.address.rstrip("/"), args.run_id)
    except CheckError as failure:
        found = [str(failure)]
    for problem in found:
        print(f"FAIL {problem}")
    if not found:
        print(f"OK {', '.join(SCREEN_ONLY_SLICES)} are refused, and an open file is served")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

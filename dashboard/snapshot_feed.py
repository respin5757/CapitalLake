"""Discover and cache an immutable research snapshot from GitHub Releases."""

import hashlib
import logging
import re
from io import BytesIO
from threading import Lock
from time import monotonic
from zipfile import BadZipFile

import pyarrow as pa
import requests

REPOSITORY = "respin5757/CapitalLake"
REFRESH_SECONDS = 600
RETRY_SECONDS = 60
MAX_BYTES = 32 * 1024 * 1024
ASSET = "research_snapshot.zip"
TAG = re.compile(r"snapshot-([0-9]{8}_[0-9]{6}_[0-9]{6})")
ARCHIVE_ERRORS = (BadZipFile, KeyError, ValueError, TypeError, OSError, pa.ArrowException)
LOG = logging.getLogger(__name__)


class SnapshotFeed:
    """One shared cache per app process, including its last readable version."""

    def __init__(self, read_research):
        self.read_research = read_research
        self.lock = Lock()
        self.next_check = 0
        self.tag = None
        self.snapshot = None
        self.stale = False

    def get(self):
        with self.lock:
            if monotonic() < self.next_check:
                return self.snapshot, self.stale
            try:
                self.refresh()
            except (requests.RequestException, *ARCHIVE_ERRORS) as error:
                LOG.warning("Snapshot refresh failed (%s)", type(error).__name__)
                self.stale = True
            self.next_check = monotonic() + (RETRY_SECONDS if self.stale else REFRESH_SECONDS)
            return self.snapshot, self.stale

    def refresh(self):
        response = requests.get(
            f"https://api.github.com/repos/{REPOSITORY}/releases",
            params={"per_page": 20},
            timeout=(3, 10),
        )
        response.raise_for_status()
        versions = sorted(
            (r for r in response.json() if r["prerelease"] and not r["draft"] and TAG.fullmatch(r["tag_name"])),
            key=lambda r: r["tag_name"], reverse=True,
        )
        for position, release in enumerate(versions[:3]):
            tag = release["tag_name"]
            if self.tag and tag <= self.tag:
                self.stale = tag != self.tag or position != 0
                return
            try:
                candidate = download(release, self.read_research)
            except (requests.RequestException, *ARCHIVE_ERRORS) as error:
                LOG.warning(
                    "Skipping unreadable snapshot %s (%s)", tag, type(error).__name__,
                    exc_info=isinstance(error, TypeError),
                )
                continue
            self.tag, self.snapshot = tag, candidate
            self.stale = position != 0
            return
        self.stale = True


def download(release, read_research):
    tag = release["tag_name"]
    asset = next((a for a in release["assets"] if a["name"] == ASSET and a["state"] == "uploaded"), None)
    if asset is None or not 0 < asset["size"] <= MAX_BYTES:
        raise ValueError("Release has no usable snapshot asset.")
    expected_url = f"https://github.com/{REPOSITORY}/releases/download/{tag}/{ASSET}"
    if asset["browser_download_url"] != expected_url:
        raise ValueError("Unexpected snapshot URL.")

    content = BytesIO()
    with requests.get(expected_url, stream=True, timeout=(3, 15)) as response:
        response.raise_for_status()
        for chunk in response.iter_content(256 * 1024):
            content.write(chunk)
            if content.tell() > asset["size"]:
                raise ValueError("Snapshot exceeded its advertised size.")
    if (
        content.tell() != asset["size"]
        or asset.get("digest") != f"sha256:{hashlib.sha256(content.getbuffer()).hexdigest()}"
    ):
        raise ValueError("Snapshot checksum or size did not match.")
    content.seek(0)
    snapshot = read_research(content, max_bytes=MAX_BYTES)
    if snapshot[0]["batch_id"] != tag.removeprefix("snapshot-"):
        raise ValueError("Snapshot metadata disagrees with its release tag.")
    return snapshot

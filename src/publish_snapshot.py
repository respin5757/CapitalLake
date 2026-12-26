"""Publish a verified checkpoint archive as a GitHub prerelease."""

import argparse
import hashlib
import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from batch_utils import BATCH_ID, SOURCE_HASH, dbfs, landing_volume, load_published_state
from snapshot_format import MAX_SNAPSHOT_BYTES, SNAPSHOT_NAME


PREFIX = "snapshot-"
KEEP_RELEASES = 3
MEMBERS = {"metadata.json", "financials.parquet", "coverage.parquet", "reconciliation.parquet"}


def github(*args):
    return subprocess.check_output(["gh", *args], text=True, timeout=120)


def releases(repo):
    entries = json.loads(github("api", f"repos/{repo}/releases?per_page=100"))
    return {
        r["tag_name"]: r for r in entries
        if r["prerelease"] and r["tag_name"].startswith(PREFIX)
        and BATCH_ID.fullmatch(r["tag_name"].removeprefix(PREFIX))
    }


def archive_details(path, state):
    size = path.stat().st_size
    if not 0 < size <= MAX_SNAPSHOT_BYTES:
        raise ValueError("Snapshot is outside the expected size limit.")
    with ZipFile(path) as bundle:
        if set(bundle.namelist()) != MEMBERS or len(bundle.namelist()) != len(MEMBERS):
            raise ValueError("Unexpected snapshot archive members.")
        if sum(entry.file_size for entry in bundle.infolist()) > MAX_SNAPSHOT_BYTES:
            raise ValueError("Snapshot members exceed the size limit.")
        metadata = json.loads(bundle.read("metadata.json"))
        if (
            metadata["batch_id"] != state["last_batch_id"]
            or metadata["published_at"] != state["published_at"]
            or metadata["tracked_companies"] != len(state["hashes"])
            or bundle.testzip() is not None
        ):
            raise ValueError("Snapshot does not match the published checkpoint.")
    with path.open("rb") as archive:
        digest = hashlib.file_digest(archive, "sha256").hexdigest()
    return {"file": SNAPSHOT_NAME, "bytes": size, "sha256": digest}


def asset_matches(release, details):
    return any(
        a["name"] == SNAPSHOT_NAME and a["state"] == "uploaded"
        and a["size"] == details["bytes"] and a["digest"] == f"sha256:{details['sha256']}"
        for a in release["assets"]
    )


def publish(repo, archive=None):
    state = load_published_state()
    tag = f"{PREFIX}{state['last_batch_id']}"
    entries = releases(repo)
    existing = entries.get(tag)
    details = state.get("snapshot")

    if details is None and archive is None:
        if existing and not existing["draft"]:
            print(f"{tag} was already published from the verified legacy export.")
            return
        raise RuntimeError("Checkpoint has no snapshot. Seed it with the verified local export or publish a new batch.")

    if details is not None:
        if (
            details.get("file") != SNAPSHOT_NAME
            or not SOURCE_HASH.fullmatch(details.get("sha256", ""))
            or not 0 < details.get("bytes", 0) <= MAX_SNAPSHOT_BYTES
        ):
            raise ValueError("Invalid snapshot descriptor in publication state.")
        if existing and not existing["draft"]:
            if not asset_matches(existing, details):
                raise RuntimeError(f"Public release {tag} disagrees with the checkpoint.")
            print(f"{tag} already published. No data uploaded.")
            prune(repo, entries)
            return

    with TemporaryDirectory() as scratch:
        candidate = Path(scratch) / SNAPSHOT_NAME
        if archive is None:
            dbfs("cp", f"{landing_volume}/{state['last_batch_id']}/{SNAPSHOT_NAME}", str(candidate))
        else:
            candidate.write_bytes(archive.read_bytes())
        observed = archive_details(candidate, state)
        if (details is not None and observed != details) or load_published_state() != state:
            raise RuntimeError("Publication state or snapshot checksum changed.")

        if existing and not existing["draft"]:
            if not asset_matches(existing, observed):
                raise RuntimeError(f"Public release {tag} differs from the verified archive.")
        else:
            if existing is None:
                github("release", "create", tag, "--repo", repo, "--draft", "--prerelease",
                       "--title", f"Research data · {state['last_batch_id']}",
                       "--notes", "Published SEC financials, company coverage, and reconciliation results.")
            if existing is None or not asset_matches(existing, observed):
                github("release", "upload", tag, str(candidate), "--repo", repo, "--clobber")
            if not asset_matches(releases(repo)[tag], observed):
                raise RuntimeError("Uploaded release asset did not pass checksum verification.")
            if load_published_state() != state:
                raise RuntimeError("Publication advanced during upload. The snapshot remains a draft.")
            github("release", "edit", tag, "--repo", repo, "--draft=false", "--prerelease=true", "--latest=false")

        published = releases(repo)
        if published[tag]["draft"] or not asset_matches(published[tag], observed):
            raise RuntimeError("Snapshot release did not publish as expected.")
        prune(repo, published)
        print(f"Published {tag} ({observed['bytes']:,} bytes).")


def prune(repo, entries):
    published = sorted((tag for tag, release in entries.items() if not release["draft"]), reverse=True)
    for tag in published[KEEP_RELEASES:]:
        github("release", "delete", tag, "--repo", repo, "--cleanup-tag", "--yes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "respin5757/CapitalLake"))
    parser.add_argument("--archive", type=Path, help="Seed an older checkpoint from its verified local export.")
    args = parser.parse_args()
    publish(args.repo, args.archive)

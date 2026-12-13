#!/usr/bin/env python3
"""Discovery-only traversal comparison on a fresh, loopback-only Azurite fixture."""
import argparse
import base64
from collections import Counter
from dataclasses import dataclass
from email.utils import formatdate
import hashlib
import hmac
import http.client
import json
from pathlib import Path
import re
import socket
import time
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from uuid import UUID, uuid5
from xml.etree import ElementTree as ET


ACCOUNT = "devstoreaccount1"
# Azurite's public development credential.
KEY = base64.b64decode("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
                       "K1SZFPTOtr/KBHBeksoGMGw==")
HOST, PORT = "127.0.0.1", 23940
NS = UUID("085732c0-84e1-459a-a2c3-5041836b51af")
HISTORICAL_OWNERS = 128
SHARED_KEYS = 1024
CANONICAL_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def fixture_id(label):
    return str(uuid5(NS, label))


class Emulator:
    def __init__(self):
        self.http = http.client.HTTPConnection(HOST, PORT, timeout=15)

    def request(self, method, container, key="", params=None):
        # Sign the emulator account in both the canonical resource and URL path.
        path = f"/{ACCOUNT}/{container}" + ("/" + quote(key, safe="/") if key else "")
        params = params or {}
        headers = {"x-ms-date": formatdate(usegmt=True), "x-ms-version": "2021-12-02"}
        if key:
            headers["x-ms-blob-type"] = "BlockBlob"
        canonical = [method, "", "", "", "", "", "", "", "", "", "", ""]
        canonical.extend(f"{k}:{v}" for k, v in sorted(headers.items()))
        canonical.append(f"/{ACCOUNT}{path}")
        canonical.extend(f"{k}:{v}" for k, v in sorted(params.items()))
        signature = base64.b64encode(hmac.digest(KEY, "\n".join(canonical).encode(), "sha256")).decode()
        headers["Authorization"] = f"SharedKey {ACCOUNT}:{signature}"
        self.http.request(method, path + ("?" + urlencode(params) if params else ""),
                          body=b"" if method == "PUT" else None, headers=headers)
        response = self.http.getresponse()
        body = response.read()
        if response.status != (201 if method == "PUT" else 200):
            raise RuntimeError((method, response.status, body[:400]))
        return body


def is_owned(key, owners):
    # The Rust predicate requires the canonical UUID rendering on both sides.
    owner, sep, name = key.partition("/")
    return bool(sep and owner in owners and name.endswith(".batch")
                and CANONICAL_UUID.fullmatch(name[:-6]))


@dataclass
class Fixture:
    owners: set
    canonical: set
    sentinels: set
    foreign: set


def make_fixture(shared):
    owner_ids = [fixture_id(f"owner-{n}") for n in range(2 + HISTORICAL_OWNERS)]
    root, child, retired = owner_ids[:3]
    canonical = {f"{root}/{fixture_id(f'root-{i}')}.batch" for i in range(17)}
    canonical.update(f"{child}/{fixture_id(f'child-{i}')}.batch" for i in range(2))
    # A known historical owner has one physically present key in this fixture.
    canonical.add(f"{retired}/{fixture_id('retired')}.batch")
    name = fixture_id("sentinel")
    sentinels = {f"{root}/bad.batch", f"{root}/{name}.BATCH", f"{root}/{name.upper()}.batch",
                 f"{root}/nested/{name}.batch", f"{root.upper()}/{name}.batch",
                 f"{root}/{name.replace('-', '')}.batch", f"{root}/{name}",
                 f"{fixture_id('foreign-owner')}/{name}.batch", "top-level.txt"}
    foreign = {f"{fixture_id('shared-neighbor')}/{fixture_id(f'other-{n}')}.batch"
               for n in range(SHARED_KEYS if shared else 0)}
    return Fixture(set(owner_ids), canonical, sentinels, foreign)


def traverse(emulator, container, fixture, mode, cap):
    found, seen_names = set(), set()
    calls = entries = body_bytes = continuations = 0
    prefixes = sorted(fixture.owners) if mode == "per-owner" else [None]
    for owner in prefixes:
        marker = None
        markers = set()
        while True:
            params = {"comp": "list", "restype": "container"}
            if cap:
                params["maxresults"] = str(cap)
            if owner:
                params["prefix"] = owner + "/"
            if marker:
                params["marker"] = marker
                continuations += 1
            body = emulator.request("GET", container, params=params)
            calls += 1
            body_bytes += len(body)
            doc = ET.fromstring(body)
            for node in doc.findall("./Blobs/Blob/Name"):
                key = node.text
                if key in seen_names:
                    raise AssertionError(("duplicate listing entry", mode, container, key))
                seen_names.add(key)
                entries += 1
                if is_owned(key, fixture.owners):
                    found.add(key)
            marker = doc.findtext("NextMarker")
            if not marker:
                break
            if marker in markers or calls > 10000:
                raise RuntimeError("non-progressing or unbounded listing")
            markers.add(marker)
    if found != fixture.canonical:
        raise AssertionError(("owned-set mismatch", found ^ fixture.canonical))
    all_names = fixture.canonical | fixture.sentinels | fixture.foreign
    expected_seen = (all_names if mode == "flat" else
                     {k for k in all_names if k.partition("/")[0] in fixture.owners})
    if seen_names != expected_seen:
        raise AssertionError(("listed-set mismatch", mode, seen_names ^ expected_seen))
    if cap and not continuations:
        raise AssertionError("the forced-page run must traverse a continuation")
    return {"container": container, "mode": mode, "page_limit": cap or "default",
            "list_requests": calls, "initial_requests": calls-continuations,
            "continuation_requests": continuations, "listed_names": entries,
            "list_xml_bytes": body_bytes, "owned_keys": len(found),
            "owned_keys_sha256": hashlib.sha256("\n".join(sorted(found)).encode()).hexdigest()}


def run(target):
    # No cloud configuration or external credentials. The test writes only
    # empty synthetic blobs in the two new, local containers it creates.
    for attempt in range(60):
        try:
            with socket.create_connection((HOST, PORT), timeout=1):
                break
        except OSError:
            if attempt == 59:
                raise
            time.sleep(0.5)
    emulator = Emulator()
    fixtures, results = [], []
    try:
        for container, shared in [("sparse", False), ("shared", True)]:
            fixture = make_fixture(shared)
            expected = fixture.canonical | fixture.sentinels | fixture.foreign
            fixtures.append({"container": container, "owners": len(fixture.owners),
                             "historical_owners": HISTORICAL_OWNERS,
                             "empty_historical_owners": HISTORICAL_OWNERS-1,
                             "expected_owned_keys": sorted(fixture.canonical),
                             "sentinel_keys": sorted(fixture.sentinels),
                             "additional_foreign_keys": len(fixture.foreign),
                             "uploaded_empty_objects": len(expected)})
            emulator.request("PUT", container, params={"restype": "container"})
            for key in sorted(expected):
                emulator.request("PUT", container, key=key)
            for cap in (7, None):
                for mode in ("per-owner", "flat"):
                    results.append(traverse(emulator, container, fixture, mode, cap))
    finally:
        emulator.http.close()
    target.write_text(json.dumps({"fixtures": fixtures, "results": results}, indent=2) + "\n")


def verify_access_log(target, path):
    report = json.loads(target.read_text())
    stats = Counter()
    for line in path.read_text().splitlines():
        if " HTTP/" not in line:
            continue
        verb, raw, status = re.search(r'"(\S+) (\S+) HTTP/[^"]+" (\d+)', line).groups()
        url = urlsplit(raw)
        if verb == "PUT":
            assert status == "201", line
            continue
        qs = parse_qs(url.query)
        assert verb == "GET" and status == "200" and qs.get("comp") == ["list"], line
        mode = "per-owner" if "prefix" in qs else "flat"
        limit = int(qs["maxresults"][0]) if "maxresults" in qs else "default"
        stats[(url.path.rsplit("/", 1)[-1], mode, limit, bool(qs.get("marker")))] += 1
    for result in report["results"]:
        k = result["container"], result["mode"], result["page_limit"]
        assert stats.pop((*k, False), 0) == result["initial_requests"], result
        assert stats.pop((*k, True), 0) == result["continuation_requests"], result
    assert not stats, stats
    report["access_log_verified"] = True
    target.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report["results"], indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verify-log", type=Path)
    args = parser.parse_args()
    if args.verify_log:
        verify_access_log(args.output, args.verify_log)
    else:
        run(args.output)

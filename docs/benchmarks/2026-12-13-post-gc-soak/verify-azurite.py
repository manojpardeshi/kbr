"""Read the stopped Azurite 3.35 fixture's inventory and compare it with the HTTP trace."""
import collections
import json
import re
import sys
from pathlib import Path

def read_inventory(directory):
    database = json.loads((directory / "fixtures/azurite-data/__azurite_db_blob__.json").read_text())
    matches = [r["data"] for r in database["collections"] if r["name"] == "$BLOBS_COLLECTION$"]
    if len(matches) != 1:
        raise ValueError("missing Azurite blob collection")
    committed = set()
    for blob in matches[0]:
        if blob["accountName"] == "devstoreaccount1" and blob["containerName"] == "kafka-soak":
            if blob["isCommitted"] and not blob["deleted"] and blob["snapshot"] == "":
                committed.add(blob["name"])
    return committed

def report(directory):
    path = directory / "logs/azurite.log"
    requests = collections.Counter()
    written = set()
    duplicates = 0
    batches = 0
    failures = 0
    for line in path.open():
        if " HTTP/" not in line:
            continue
        match = re.search(r'"([A-Z]+) (\S+) HTTP/[\d.]+" (\d+) ', line)
        if match is None:
            raise ValueError("unrecognized request in provider log")
        verb, resource, code = match.groups()
        requests[verb] += 1
        prefix = "/devstoreaccount1/kafka-soak/"
        if verb == "PUT" and resource.startswith(prefix) and resource.endswith(".batch") and code == "201":
            key = resource[len(prefix):]
            duplicates += int(key in written)
            written.add(key)
        if verb == "POST" and "comp=batch" in resource and code == "202":
            batches += 1
        if not code.startswith("2"):
            failures += 1
    events = [json.loads(x) for x in (directory / "evidence.jsonl").read_text().splitlines()]
    child = {e["child_object_key"] for e in events if e["event"] == "cycle_completed"}
    live = read_inventory(directory)
    if not child or duplicates or failures or not child <= written or live != written-child:
        raise ValueError(f"provider mismatch: {len(child-written)} never-uploaded children; "
                         f"{len(live-(written-child))} unexpected live; "
                         f"{len((written-child)-live)} missing live; "
                         f"{duplicates} duplicate uploads; {failures} failed HTTP requests")
    if batches != len(child):
        raise ValueError("expected exactly one Blob Batch request per cycle")
    return dict(http_requests=sum(requests.values()), requests_by_verb=dict(requests),
                non_2xx_responses=failures, distinct_batch_objects_uploaded=len(written),
                child_objects_collected=len(child), committed_inventory=len(live), delete_batch_requests=batches)

if __name__ == "__main__":
    print(json.dumps(report(Path(sys.argv[1])), indent=2, sort_keys=True))

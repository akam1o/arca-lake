#!/usr/bin/env python3
"""S3 operations for the post-0.2.1 hardening checks (hardening-b.py), run
on the client host next to three-host-client.py (its signing and request
code is reused). Reads a JSON list of operations on stdin and prints one
JSON object with a result per operation and the count of HTTP attempts.

  hardening-b-client.py GATEWAY CREDS < ops.json

GATEWAY: label=host:port. CREDS: the three-host client's credentials file.
Operations:

  {"op": "put", "key": K, "size": N, "seed": S, "meta": {...}, "ctype": T}
  {"op": "get", "key": K}
  {"op": "head", "key": K}
  {"op": "mkbucket", "bucket": B}

Bodies are generated from the seed (three-host-client.body_for). Requests
are sequential (concurrency 1) and paced to at most RATE per second; the
client makes one HTTP attempt per operation (no retries of its own).
"""

import hashlib
import importlib.util
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
RATE = 20.0  # requests per second at most (the B envelope)
KEPT_HEADERS = ("etag", "content-length", "content-type", "x-amz-meta-b2", "last-modified")


def load_client():
    spec = importlib.util.spec_from_file_location("tclient", os.path.join(HERE, "three-host-client.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def run_ops(tc, gw, ops, bucket, rate=RATE, sleep=time.sleep, clock=time.monotonic):
    """Run `ops` in order; returns (results, attempts)."""
    out = []
    attempts = 0
    next_at = clock()
    for o in ops:
        wait = next_at - clock()
        if wait > 0:
            sleep(wait)
        next_at = max(next_at, clock()) + 1.0 / rate
        attempts += 1
        b = o.get("bucket", bucket)
        if o["op"] == "mkbucket":
            res = tc.call(gw, "PUT", f"/{o['bucket']}", b"", keep_body=True)
            out.append({"op": "mkbucket", "status": res[0], "hint": res[3], "err": res[4]})
            continue
        path = f"/{b}/{o['key']}"
        if o["op"] == "put":
            body = tc.body_for(o["seed"], o["size"])
            headers = {f"x-amz-meta-{k}": v for k, v in (o.get("meta") or {}).items()}
            if o.get("ctype"):
                headers["Content-Type"] = o["ctype"]
            res = tc.call(gw, "PUT", path, body, keep_body=True, headers=headers, timeout=120)
            out.append({"op": "put", "key": o["key"], "status": res[0], "hint": res[3], "err": res[4],
                        "sha": hashlib.sha256(body).hexdigest(), "size": len(body),
                        "etag": (res[5] or {}).get("headers", {}).get("etag")})
        elif o["op"] in ("get", "head"):
            method = o["op"].upper()
            res = tc.call(gw, method, path, keep_body=True, timeout=120)
            hdrs = (res[5] or {}).get("headers", {})
            out.append({"op": o["op"], "key": o["key"], "status": res[0], "hint": res[3], "err": res[4],
                        "sha": res[1] if method == "GET" else None, "len": res[2],
                        "headers": {k: hdrs[k] for k in KEPT_HEADERS if k in hdrs}})
        else:
            raise ValueError(f"unknown op {o['op']}")
    return out, attempts


def main():
    gw_spec, creds = sys.argv[1], sys.argv[2]
    bucket = sys.argv[3] if len(sys.argv) > 3 else "hardening-b"
    tc = load_client()
    tc.load_creds(creds)
    gw = tc.Gateways(gw_spec).items[0]
    ops = json.load(sys.stdin)
    results, attempts = run_ops(tc, gw, ops, bucket)
    print(json.dumps({"results": results, "attempts": attempts}))


if __name__ == "__main__":
    main()

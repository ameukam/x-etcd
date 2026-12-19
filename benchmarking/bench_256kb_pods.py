#!/usr/bin/env python3
"""Fixed-arrival creates of ~256 KiB Pods, then paginated LISTs, through kube-apiserver.

Run it from a VM in the cluster's region against one store at a time. The
kubeconfig is the JSON from `kubectl config view --raw -o json` with embedded
certificates. Every scheduled create is kept in attempts.jsonl; a create that
returned an error may still have committed, so the audit reports those apart.
Compare latency between stores only when both delivered every slot.
"""
import argparse
import base64
import hashlib
import http.client
import json
import math
import os
import ssl
import tempfile
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

TARGET = 256 * 1024
CHUNK = 1000
ANNOTATION_KEY = "bench.xetcd.io/p-%03d"
# Kubernetes caps the summed annotation keys and values at 256 KiB, so only 192 KiB goes there; the rest is env.
ANNOTATION_CHUNKS = 192 * 1024 // (CHUNK + len(ANNOTATION_KEY % 0))


def payload(seed, n):
    """n ASCII characters that do not compress, distinct per seed."""
    return base64.b64encode(hashlib.shake_256(seed.encode()).digest(n * 3 // 4 + 3)).decode()[:n]


def build_pod(ns, name, pad):
    data = payload(f"{ns}/{name}", pad)
    chunks = [data[o:o + CHUNK] for o in range(0, pad, CHUNK)]
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": ns,
            "annotations": {ANNOTATION_KEY % i: c for i, c in enumerate(chunks[:ANNOTATION_CHUNKS])},
        },
        "spec": {
            # No scheduler has this name, so no kubelet ever touches the Pod.
            "schedulerName": "noop-benchmark-scheduler",
            "containers": [{
                "name": "pause",
                "image": "registry.k8s.io/pause:3.9",
                "env": [{"name": f"P{i:03d}", "value": c} for i, c in enumerate(chunks[ANNOTATION_CHUNKS:])],
            }],
        },
    }


def run_schedule(n, rate, workers, fn):
    """Offer fn(slot) at fixed arrival times. fn returns an HTTP status; exceptions are recorded, not retried."""
    out = [None] * n
    t0 = time.perf_counter()

    def one(i):
        start = time.perf_counter() - t0
        code, err = 0, ""
        try:
            code = fn(i)
        except Exception as e:  # every failure is an observation
            err = f"{type(e).__name__}: {e}"
        out[i] = {"slot": i, "sched_s": i / rate, "start_s": start, "end_s": time.perf_counter() - t0, "code": code, "error": err}

    with ThreadPoolExecutor(workers) as ex:
        for i in range(n):
            delay = t0 + i / rate - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            ex.submit(one, i)
    return out


def pct(values, p):
    """Nearest rank."""
    s = sorted(values)
    return s[max(0, math.ceil(p * len(s)) - 1)] if s else None


def summarize(attempts, rate, ok_code=201):
    ok = [a for a in attempts if a["code"] == ok_code]
    # Latency counts from the scheduled arrival, so queueing behind a slow store is not hidden.
    ms = [(a["end_s"] - a["sched_s"]) * 1000 for a in ok]
    return {
        "slots": len(attempts),
        "ok": len(ok),
        "errors": len(attempts) - len(ok),
        # A slot dispatched more than one interval late was not offered on schedule.
        "missed_slots": sum(a["start_s"] - a["sched_s"] > 1 / rate for a in attempts),
        "arrival_ms": {k: pct(ms, p) for k, p in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("max", 1.0))},
    }


def audit(attempts, present, ok_code=201):
    """A create that failed or timed out may have committed: report it, never count it as lost or as delivered."""
    acked = {f"pod-{a['slot']:05d}" for a in attempts if a["code"] == ok_code}
    return {
        "acknowledged": len(acked),
        "present": len(present),
        "acknowledged_missing": sorted(acked - present),
        "unacknowledged_present": sorted(present - acked),
    }


def make_client(kubeconfig_json, timeout):
    with open(kubeconfig_json) as f:
        cfg = json.load(f)
    cluster, user = cfg["clusters"][0]["cluster"], cfg["users"][0]["user"]
    tmp = tempfile.mkdtemp(prefix="bench-256kb-tls-")
    paths = {}
    for key, data in (("ca", cluster["certificate-authority-data"]), ("crt", user["client-certificate-data"]), ("key", user["client-key-data"])):
        paths[key] = os.path.join(tmp, key)
        with open(os.open(paths[key], os.O_WRONLY | os.O_CREAT, 0o600), "wb") as f:
            f.write(base64.b64decode(data))
    ctx = ssl.create_default_context(cafile=paths["ca"])
    ctx.load_cert_chain(paths["crt"], paths["key"])
    ctx.check_hostname = False  # a kOps kubeconfig addresses the server by IP; the CA is still verified
    url = urllib.parse.urlsplit(cluster["server"])
    local = threading.local()

    def req(method, path, body=None, content_type="application/json", accept="application/json"):
        conn = getattr(local, "conn", None)
        if conn is None:
            conn = local.conn = http.client.HTTPSConnection(url.hostname, url.port or 443, context=ctx, timeout=timeout)
        headers = {"Accept": accept}
        if body is not None:
            headers["Content-Type"] = content_type
        try:
            conn.request(method, path, body=body, headers=headers)
            resp = conn.getresponse()
            return resp.status, resp.read()
        except Exception:
            conn.close()
            local.conn = None
            raise

    return req


def traverse(req, ns, limit):
    """One consistent paginated LIST of the namespace; returns per-page records and the Pod names."""
    pages, names, token = [], set(), ""
    while True:
        path = f"/api/v1/namespaces/{ns}/pods?limit={limit}" + (f"&continue={urllib.parse.quote(token)}" if token else "")
        t = time.perf_counter()
        code, raw = req("GET", path)
        pages.append({"ms": (time.perf_counter() - t) * 1000, "bytes": len(raw), "code": code})
        if code != 200:
            raise RuntimeError(f"LIST page {len(pages)} returned {code}: {raw[:200]!r}")
        body = json.loads(raw)
        names.update(item["metadata"]["name"] for item in body["items"])
        token = body["metadata"].get("continue", "")
        if not token:
            return pages, names


def calibrate(req, ns):
    """Pad until the stored protobuf encoding is 256 KiB; server-added fields make the overhead unknowable offline."""
    pad = TARGET - 8192
    for attempt in range(3):
        name = f"probe-{attempt}"
        code, raw = req("POST", f"/api/v1/namespaces/{ns}/pods", json.dumps(build_pod(ns, name, pad)))
        if code != 201:
            raise RuntimeError(f"probe create returned {code}: {raw[:300]!r}")
        code, raw = req("GET", f"/api/v1/namespaces/{ns}/pods/{name}", accept="application/vnd.kubernetes.protobuf")
        size = len(raw)
        req("DELETE", f"/api/v1/namespaces/{ns}/pods/{name}?gracePeriodSeconds=0")
        if code == 200 and abs(size - TARGET) <= 1024:
            return pad, size
        pad += TARGET - size
    raise RuntimeError(f"could not calibrate the Pod to {TARGET} bytes (last size {size})")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("kubeconfig_json")
    ap.add_argument("label", help="store label, also the namespace suffix")
    ap.add_argument("out_dir")
    ap.add_argument("--pods", type=int, default=2000)
    ap.add_argument("--rate", type=float, default=10, help="scheduled creates per second")
    ap.add_argument("--limit", type=int, default=50, help="LIST page size")
    ap.add_argument("--traversals", type=int, default=10)
    ap.add_argument("--workers", type=int, default=64)
    ap.add_argument("--timeout", type=float, default=60, help="per-request seconds")
    args = ap.parse_args()

    os.makedirs(args.out_dir)  # refuse to overwrite an earlier run
    req = make_client(args.kubeconfig_json, args.timeout)
    ns = f"bench-256kb-{args.label}"
    code, raw = req("POST", "/api/v1/namespaces", json.dumps({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}}))
    if code != 201:
        raise SystemExit(f"namespace create returned {code}: {raw[:300]!r}")
    # Pod admission needs the default ServiceAccount, which the controller manager creates asynchronously.
    deadline = time.monotonic() + 60
    while req("GET", f"/api/v1/namespaces/{ns}/serviceaccounts/default")[0] != 200:
        if time.monotonic() > deadline:
            raise SystemExit("default ServiceAccount did not appear within 60 s")
        time.sleep(0.5)

    pad, pod_bytes = calibrate(req, ns)

    def create(i):
        return req("POST", f"/api/v1/namespaces/{ns}/pods", json.dumps(build_pod(ns, f"pod-{i:05d}", pad)))[0]

    attempts = run_schedule(args.pods, args.rate, args.workers, create)
    with open(os.path.join(args.out_dir, "attempts.jsonl"), "w") as f:
        f.writelines(json.dumps(a) + "\n" for a in attempts)

    summary = {
        "label": args.label, "pods": args.pods, "rate": args.rate, "limit": args.limit,
        "pod_protobuf_bytes": pod_bytes, "padding_chars": pad,
        "creates": summarize(attempts, args.rate),
    }
    traversals, present = [], set()
    for _ in range(args.traversals):
        t = time.perf_counter()
        pages, present = traverse(req, ns, args.limit)
        traversals.append({"ms": (time.perf_counter() - t) * 1000, "pages": pages})
    with open(os.path.join(args.out_dir, "traversals.json"), "w") as f:
        json.dump(traversals, f)
    page_ms = [p["ms"] for t in traversals for p in t["pages"]]
    summary["paginated_list"] = {
        "traversals": len(traversals),
        "pages_per_traversal": len(traversals[-1]["pages"]),
        "bytes_per_traversal": sum(p["bytes"] for p in traversals[-1]["pages"]),
        "traversal_ms": {k: pct([t["ms"] for t in traversals], p) for k, p in (("p50", 0.5), ("max", 1.0))},
        "page_ms": {k: pct(page_ms, p) for k, p in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("max", 1.0))},
    }
    summary["audit"] = audit(attempts, present)

    # Stress observation only: one response holds every Pod. A failure here is a result, not a run error.
    t = time.perf_counter()
    try:
        code, raw = req("GET", f"/api/v1/namespaces/{ns}/pods", accept="application/vnd.kubernetes.protobuf")
        summary["unpaginated_list"] = {"code": code, "bytes": len(raw), "ms": (time.perf_counter() - t) * 1000}
    except Exception as e:
        summary["unpaginated_list"] = {"error": f"{type(e).__name__}: {e}", "ms": (time.perf_counter() - t) * 1000}

    req("DELETE", f"/api/v1/namespaces/{ns}")
    with open(os.path.join(args.out_dir, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    if summary["audit"]["acknowledged_missing"]:
        raise SystemExit("AUDIT FAILED: acknowledged Pods are missing")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
GKE 5-Phase Mixed AI Workload Benchmark scaled to 5,000 KWOK nodes
running on Kubernetes v1.37.2 + 3-zone multi-AZ HA Raft x-etcd (main :14001, leases :14003).
"""
import json, math, os, re, ssl, subprocess, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor

NODES = int(os.environ.get("KWOK_NODES", "5000"))
TRAIN_MIX = int(NODES * 50000 / 65000)  # 3846
INFER_INIT = NODES - TRAIN_MIX          # 1154
NS = "gke-ai-5k"

ctx = ssl.create_default_context(cafile="/etc/xetcd-k8s/ca.crt")
ctx.load_cert_chain("/etc/xetcd-k8s/admin.crt", "/etc/xetcd-k8s/admin.key")
ctx.check_hostname = False
BASE = "https://127.0.0.1:6443"

def req(method, path, body=None, ct="application/json"):
    r = urllib.request.Request(BASE + path, data=(body.encode() if isinstance(body, str) else body), method=method)
    if body is not None:
        r.add_header("Content-Type", ct)
    with urllib.request.urlopen(r, context=ctx, timeout=60) as resp:
        return resp.status, resp.read()

def get_metrics(path):
    _, raw = req("GET", "/metrics")
    open(path, "wb").write(raw)

def create_kwok_nodes():
    t0 = time.perf_counter()
    def make_node(i):
        node = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {
                "name": f"kwok-node-{i:05d}",
                "annotations": {"kwok.x-k8s.io/node": "fake"},
                "labels": {"type": "kwok", "kubernetes.io/hostname": f"kwok-node-{i:05d}"},
            },
            "spec": {},
            "status": {
                "allocatable": {"cpu": "64", "memory": "256Gi", "pods": "110"},
                "capacity": {"cpu": "64", "memory": "256Gi", "pods": "110"},
                "phase": "Running",
                "conditions": [{
                    "type": "Ready", "status": "True",
                    "reason": "KubeletReady", "message": "kubelet is posting ready status",
                }],
            },
        }
        try:
            req("POST", "/api/v1/nodes", json.dumps(node))
        except urllib.error.HTTPError as e:
            if e.code != 409:
                raise
    with ThreadPoolExecutor(max_workers=64) as ex:
        list(ex.map(make_node, range(NODES)))
    dt = time.perf_counter() - t0
    print(f"[SETUP] Created {NODES} KWOK nodes in {dt:.2f}s ({NODES/dt:.1f} nodes/s)", flush=True)

def setup_namespace_and_classes():
    for path, obj in [
        ("/api/v1/namespaces", {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}}),
        ("/apis/scheduling.k8s.io/v1/priorityclasses", {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": "ai-training-low"}, "value": 1000000, "preemptionPolicy": "PreemptLowerPriority"}),
        ("/apis/scheduling.k8s.io/v1/priorityclasses", {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": "ai-inference-high"}, "value": 2000000, "preemptionPolicy": "PreemptLowerPriority"}),
        (f"/api/v1/namespaces/{NS}/services", {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "ai-headless"}, "spec": {"clusterIP": "None", "selector": {"app": "ai"}}}),
    ]:
        try:
            req("POST", path, json.dumps(obj))
        except urllib.error.HTTPError as e:
            if e.code != 409:
                raise

def make_sts(name, replicas, prio_class):
    # GKE 65k pattern: StatefulSet with hostPort (1 pod/node), automountServiceAccountToken=false, Parallel podManagementPolicy
    return {
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": {"name": name, "namespace": NS},
        "spec": {
            "serviceName": "ai-headless",
            "podManagementPolicy": "Parallel",
            "replicas": replicas,
            "selector": {"matchLabels": {"workload": name}},
            "template": {
                "metadata": {"labels": {"app": "ai", "workload": name}},
                "spec": {
                    "priorityClassName": prio_class,
                    "automountServiceAccountToken": False,
                    "terminationGracePeriodSeconds": 0,
                    "containers": [{
                        "name": "worker",
                        "image": "registry.k8s.io/pause:3.9",
                        "ports": [{"containerPort": 8080, "hostPort": 18080}],
                        "resources": {"requests": {"cpu": "60", "memory": "200Gi"}},
                    }],
                },
            },
        },
    }

def upsert_sts(name, replicas, prio_class):
    try:
        req("POST", f"/apis/apps/v1/namespaces/{NS}/statefulsets", json.dumps(make_sts(name, replicas, prio_class)))
    except urllib.error.HTTPError as e:
        if e.code == 409:
            req("PATCH", f"/apis/apps/v1/namespaces/{NS}/statefulsets/{name}", json.dumps({"spec": {"replicas": replicas}}), ct="application/merge-patch+json")
        else:
            raise

def delete_sts(name):
    try:
        req("DELETE", f"/apis/apps/v1/namespaces/{NS}/statefulsets/{name}")
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise

def wait_sts_ready(name, want_ready, timeout=300):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        try:
            _, raw = req("GET", f"/apis/apps/v1/namespaces/{NS}/statefulsets/{name}")
            st = json.loads(raw).get("status", {})
            ready = st.get("readyReplicas", 0)
            if ready == want_ready:
                return time.perf_counter() - t0
        except urllib.error.HTTPError as e:
            if e.code == 404 and want_ready == 0:
                return time.perf_counter() - t0
        time.sleep(0.5)
    raise RuntimeError(f"timeout waiting for sts {name} readyReplicas={want_ready} (last={st})")

def wait_pods_count(workload, want, timeout=300):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        _, raw = req("GET", f"/api/v1/namespaces/{NS}/pods?labelSelector=workload={workload}&resourceVersion=0")
        items = json.loads(raw).get("items", [])
        if len(items) == want:
            return time.perf_counter() - t0
        time.sleep(0.5)
    raise RuntimeError(f"timeout waiting for {workload} pods={want}, got={len(items)}")

def hist_delta(before_path, after_path, metric_name):
    def load(p):
        b, s, c = {}, {}, {}
        for line in open(p):
            if not line.startswith(metric_name): continue
            if "_bucket{" in line or "_count{" in line or "_sum{" in line:
                m = re.match(r'^([a-zA-Z0-9_]+)\{([^}]*)\}\s+([0-9eE.+-]+)$', line.strip())
                if not m: continue
                lbls = dict(re.findall(r'([a-zA-Z0-9_]+)="([^"]*)"', m.group(2)))
                if "_bucket{" in line:
                    le = lbls.pop("le")
                    k = lbls.get("operation") or f"{lbls.get('verb')}:{lbls.get('resource')}:{lbls.get('scope')}"
                    b.setdefault(k, {})[le] = b.get(k, {}).get(le, 0.0) + float(m.group(3))
                elif "_count{" in line:
                    k = lbls.get("operation") or f"{lbls.get('verb')}:{lbls.get('resource')}:{lbls.get('scope')}"
                    c[k] = c.get(k, 0.0) + float(m.group(3))
                else:
                    k = lbls.get("operation") or f"{lbls.get('verb')}:{lbls.get('resource')}:{lbls.get('scope')}"
                    s[k] = s.get(k, 0.0) + float(m.group(3))
        return b, s, c
    bb, bs, bc = load(before_path)
    ab, as_, ac = load(after_path)
    out = []
    for k in ac:
        tot = ac[k] - bc.get(k, 0.0)
        if tot <= 0: continue
        sm = as_[k] - bs.get(k, 0.0)
        db = {le: max(0.0, ab[k][le] - bb.get(k, {}).get(le, 0.0)) for le in ab[k]}
        sorted_les = sorted([x for x in db if x != "+Inf"], key=float)
        lowest = float(sorted_les[0])
        def q(p):
            target = p * tot
            prev_le, prev_c = 0.0, 0.0
            for ls in sorted_les:
                cnt, lf = db[ls], float(ls)
                if cnt >= target:
                    if prev_le == 0.0:
                        return f"<{lowest*1000:.0f}ms"
                    frac = (target - prev_c) / max(1e-9, cnt - prev_c)
                    return f"{(prev_le + frac*(lf - prev_le))*1000:.1f}ms"
                prev_le, prev_c = lf, cnt
            return f">{sorted_les[-1]}s"
        out.append((int(tot), sm/tot*1000.0, q(0.5), q(0.9), q(0.99), k))
    return sorted(out, key=lambda x: -x[0])

def main():
    create_kwok_nodes()
    setup_namespace_and_classes()
    time.sleep(3)
    get_metrics("/tmp/kwok5k-before.prom")

    # Phase 1: Single 5,000-pod training workload from empty -> Running -> delete to empty
    t1_start = time.perf_counter()
    upsert_sts("training", NODES, "ai-training-low")
    dt_p1_up = wait_sts_ready("training", NODES)
    delete_sts("training")
    dt_p1_del = wait_pods_count("training", 0)
    print(f"[PHASE 1] Single {NODES}-pod training: up={dt_p1_up:.2f}s ({NODES/dt_p1_up:.1f} pods/s), delete={dt_p1_del:.2f}s ({NODES/dt_p1_del:.1f} pods/s)", flush=True)

    # Phase 2: Mixed workload — 3,846 training + 1,154 high-priority inference concurrently
    upsert_sts("training", TRAIN_MIX, "ai-training-low")
    dt_p2_tr = wait_sts_ready("training", TRAIN_MIX)
    upsert_sts("inference", INFER_INIT, "ai-inference-high")
    dt_p2_inf = wait_sts_ready("inference", INFER_INIT)
    print(f"[PHASE 2] Mixed ({TRAIN_MIX} train + {INFER_INIT} infer): train={dt_p2_tr:.2f}s ({TRAIN_MIX/dt_p2_tr:.1f}/s), infer={dt_p2_inf:.2f}s ({INFER_INIT/dt_p2_inf:.1f}/s)", flush=True)

    # Phase 3: Preemption storm — scale inference 1,154 -> 5,000, preempting 3,846 training pods
    upsert_sts("inference", NODES, "ai-inference-high")
    dt_p3_preempt = wait_sts_ready("inference", NODES)
    print(f"[PHASE 3] Preemption storm (infer {INFER_INIT}->{NODES}, preempting {TRAIN_MIX} train): {dt_p3_preempt:.2f}s ({TRAIN_MIX/dt_p3_preempt:.1f} preempts/s)", flush=True)

    # Phase 4: Scale down inference 5,000 -> 1,154, pending 3,846 training pods recover
    upsert_sts("inference", INFER_INIT, "ai-inference-high")
    dt_p4_rec = wait_sts_ready("training", TRAIN_MIX)
    print(f"[PHASE 4] Recovery (infer {NODES}->{INFER_INIT}, {TRAIN_MIX} train resumed): {dt_p4_rec:.2f}s ({TRAIN_MIX/dt_p4_rec:.1f} pods/s)", flush=True)

    # Phase 5: Drain all workloads
    delete_sts("training")
    delete_sts("inference")
    dt_p5 = wait_pods_count("training", 0) + wait_pods_count("inference", 0)
    print(f"[PHASE 5] Drain all {NODES} pods: {dt_p5:.2f}s", flush=True)

    get_metrics("/tmp/kwok5k-after.prom")
    print("\n=== etcd_request_duration_seconds across all 5 phases (5,000 KWOK nodes, 3-AZ HA Raft x-etcd) ===")
    for n, avg, p50, p90, p99, k in hist_delta("/tmp/kwok5k-before.prom", "/tmp/kwok5k-after.prom", "etcd_request_duration_seconds")[:10]:
        print(f"  op={k:28s} n={n:6d} avg={avg:6.2f}ms p50={p50:>7s} p90={p90:>7s} p99={p99:>7s}")
    print("\n=== apiserver_request_duration_seconds (pods/leases/nodes) ===")
    for n, avg, p50, p90, p99, k in hist_delta("/tmp/kwok5k-before.prom", "/tmp/kwok5k-after.prom", "apiserver_request_duration_seconds"):
        if any(r in k for r in (":pods:", ":leases:", ":nodes:")):
            print(f"  {k:34s} n={n:6d} avg={avg:6.2f}ms p50={p50:>7s} p90={p90:>7s} p99={p99:>7s}")

if __name__ == "__main__":
    main()

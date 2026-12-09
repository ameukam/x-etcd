import base64, hashlib, json, math, os, subprocess, sys, time, urllib.request, ssl, tempfile
from concurrent.futures import ThreadPoolExecutor

kubeconfig = sys.argv[1]
label = sys.argv[2]
ns = "xetcd-list-bench"
num_pods = 150
list_iters = 20

# Extract apiserver URL + client certs from kubeconfig via kubectl config view --raw -o json
cfg = json.loads(subprocess.check_output(["kubectl", f"--kubeconfig={kubeconfig}", "config", "view", "--raw", "-o", "json"]))
cluster = cfg["clusters"][0]["cluster"]
user = cfg["users"][0]["user"]
server = cluster["server"].rstrip("/")

tmp = tempfile.mkdtemp(prefix="xetcd-bench-tls-")
ca_p = os.path.join(tmp, "ca.crt")
cert_p = os.path.join(tmp, "client.crt")
key_p = os.path.join(tmp, "client.key")
open(ca_p, "wb").write(base64.b64decode(cluster["certificate-authority-data"]))
open(cert_p, "wb").write(base64.b64decode(user["client-certificate-data"]))
open(key_p, "wb").write(base64.b64decode(user["client-key-data"]))

ctx = ssl.create_default_context(cafile=ca_p)
ctx.load_cert_chain(certfile=cert_p, keyfile=key_p)
# kOps kubeconfig uses server IP with tls-server-name; disable hostname check while keeping CA verification
ctx.check_hostname = False

def req(method, path, body=None, content_type="application/json", accept="application/json"):
    url = server + path
    data = body.encode("utf-8") if isinstance(body, str) else body
    r = urllib.request.Request(url, data=data, method=method)
    r.add_header("Accept", accept)
    if data is not None:
        r.add_header("Content-Type", content_type)
    t0 = time.perf_counter()
    with urllib.request.urlopen(r, context=ctx, timeout=120) as resp:
        raw = resp.read()
        code = resp.status
    dt = (time.perf_counter() - t0) * 1000.0
    return code, len(raw), dt, raw

def pct(arr, p):
    if not arr: return 0.0
    s = sorted(arr)
    idx = min(len(s)-1, max(0, int(math.ceil(p * len(s))) - 1))
    return s[idx]

# Build 95KB incompressible high-entropy Pod template (so stored protobuf in x-etcd is ~100KB incompressible!)
def make_annotations():
    ann = {}
    for i in range(92):
        raw = bytearray()
        ctr = 0
        while len(raw) < 750:
            raw.extend(hashlib.sha512(f"bench-100kb-incomp-{i}-{ctr}".encode()).digest())
            ctr += 1
        ann[f"bench.xetcd.io/payload-{i:02d}"] = base64.b64encode(bytes(raw[:750])).decode("ascii")
    return ann

BASE_ANN = make_annotations()

# Reset namespace
subprocess.run(["kubectl", f"--kubeconfig={kubeconfig}", "delete", "ns", ns, "--ignore-not-found", "--wait=true"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
req("POST", "/api/v1/namespaces", json.dumps({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}}))

# 1. CREATE 150 incompressible ~100KB Pods (concurrency=8, unscheduled via nodeName? No, leave scheduler normal or pause? Use schedulerName: none so kubelet doesn't interfere with storage timing!)
def create_one(i):
    pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": f"pod-{i:04d}",
            "namespace": ns,
            "labels": {"app": "xetcd-bench", "shard": str(i % 10)},
            "annotations": BASE_ANN,
        },
        "spec": {
            "schedulerName": "noop-benchmark-scheduler",
            "containers": [{"name": "pause", "image": "registry.k8s.io/pause:3.9"}],
        },
    }
    code, sz, dt, _ = req("POST", f"/api/v1/namespaces/{ns}/pods", json.dumps(pod))
    assert code == 201, f"create failed: {code}"
    return dt, sz

t_c0 = time.perf_counter()
with ThreadPoolExecutor(max_workers=8) as ex:
    create_res = list(ex.map(create_one, range(num_pods)))
t_c_tot = time.perf_counter() - t_c0
create_dts = [x[0] for x in create_res]
pod_json_sz = create_res[0][1]

# Measure exact protobuf size of one pod via Accept: application/vnd.kubernetes.protobuf
_, pod_pb_sz, _, _ = req("GET", f"/api/v1/namespaces/{ns}/pods/pod-0000", accept="application/vnd.kubernetes.protobuf")

# 2. Quorum LIST (resourceVersion="" -> directly hits x-etcd Range/RangeStream over 150 x 100KB pods!)
quorum_dts, quorum_bytes = [], []
for _ in range(list_iters):
    code, sz, dt, _ = req("GET", f"/api/v1/namespaces/{ns}/pods", accept="application/vnd.kubernetes.protobuf")
    assert code == 200
    quorum_dts.append(dt)
    quorum_bytes.append(sz)

# 3. Watch-cache LIST (resourceVersion="0")
cache_dts, cache_bytes = [], []
for _ in range(list_iters):
    code, sz, dt, _ = req("GET", f"/api/v1/namespaces/{ns}/pods?resourceVersion=0", accept="application/vnd.kubernetes.protobuf")
    assert code == 200
    cache_dts.append(dt)
    cache_bytes.append(sz)

# 4. PATCH 50 pods (triggers full 100KB read-modify-write in x-etcd!)
def patch_one(i):
    body = json.dumps({"metadata": {"annotations": {"bench.xetcd.io/updated": str(time.time())}}})
    code, sz, dt, _ = req("PATCH", f"/api/v1/namespaces/{ns}/pods/pod-{i:04d}", body, content_type="application/merge-patch+json")
    assert code == 200
    return dt

t_p0 = time.perf_counter()
with ThreadPoolExecutor(max_workers=8) as ex:
    patch_dts = list(ex.map(patch_one, range(50)))
t_p_tot = time.perf_counter() - t_p0

# 5. DELETE 150 pods
def del_one(i):
    code, sz, dt, _ = req("DELETE", f"/api/v1/namespaces/{ns}/pods/pod-{i:04d}?gracePeriodSeconds=0")
    assert code in (200, 202)
    return dt

t_d0 = time.perf_counter()
with ThreadPoolExecutor(max_workers=8) as ex:
    del_dts = list(ex.map(del_one, range(num_pods)))
t_d_tot = time.perf_counter() - t_d0

subprocess.run(["kubectl", f"--kubeconfig={kubeconfig}", "delete", "ns", ns, "--ignore-not-found", "--wait=false"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

summary = {
    "backend": label,
    "num_pods": num_pods,
    "pod_json_bytes": pod_json_sz,
    "pod_protobuf_bytes": pod_pb_sz,
    "create_qps": round(num_pods / t_c_tot, 2),
    "create_ms": {"avg": round(sum(create_dts)/len(create_dts), 2), "p50": round(pct(create_dts, 0.5), 2), "p90": round(pct(create_dts, 0.9), 2), "p99": round(pct(create_dts, 0.99), 2)},
    "quorum_list_mb": round(quorum_bytes[0] / (1024*1024), 2),
    "quorum_list_ms": {"avg": round(sum(quorum_dts)/len(quorum_dts), 2), "p50": round(pct(quorum_dts, 0.5), 2), "p90": round(pct(quorum_dts, 0.9), 2), "p99": round(pct(quorum_dts, 0.99), 2)},
    "cache_list_mb": round(cache_bytes[0] / (1024*1024), 2),
    "cache_list_ms": {"avg": round(sum(cache_dts)/len(cache_dts), 2), "p50": round(pct(cache_dts, 0.5), 2), "p90": round(pct(cache_dts, 0.9), 2), "p99": round(pct(cache_dts, 0.99), 2)},
    "patch_qps": round(50 / t_p_tot, 2),
    "patch_ms": {"avg": round(sum(patch_dts)/len(patch_dts), 2), "p50": round(pct(patch_dts, 0.5), 2), "p90": round(pct(patch_dts, 0.9), 2), "p99": round(pct(patch_dts, 0.99), 2)},
    "delete_qps": round(num_pods / t_d_tot, 2),
    "delete_ms": {"avg": round(sum(del_dts)/len(del_dts), 2), "p50": round(pct(del_dts, 0.5), 2), "p90": round(pct(del_dts, 0.9), 2), "p99": round(pct(del_dts, 0.99), 2)},
}
print(json.dumps(summary, indent=2))

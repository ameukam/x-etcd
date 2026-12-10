#!/usr/bin/env bash
set -euo pipefail
K8S_VER="v1.37.2"
KWOK_VER="v0.8.0"
mkdir -p /opt/k8s/bin /etc/xetcd-k8s

echo "=== [1/4] Downloading Kubernetes ${K8S_VER} + KWOK ${KWOK_VER} ==="
for BIN in kube-apiserver kube-controller-manager kube-scheduler kubectl; do
  if [ ! -x "/opt/k8s/bin/${BIN}" ]; then
    curl -fsSL "https://dl.k8s.io/release/${K8S_VER}/bin/linux/amd64/${BIN}" -o "/opt/k8s/bin/${BIN}" &
  fi
done
if [ ! -x /opt/k8s/bin/kwok ]; then
  curl -fsSL "https://github.com/kubernetes-sigs/kwok/releases/download/${KWOK_VER}/kwok-linux-amd64" -o /opt/k8s/bin/kwok &
fi
wait
chmod +x /opt/k8s/bin/*

echo "=== [2/4] Generating PKI + admin.kubeconfig ==="
cd /etc/xetcd-k8s
if [ ! -f ca.crt ]; then
  openssl genrsa -out ca.key 2048 2>/dev/null
  openssl req -x509 -new -nodes -key ca.key -subj "/CN=xetcd-k8s-ca" -days 7 -out ca.crt 2>/dev/null
  openssl genrsa -out sa.key 2048 2>/dev/null
  openssl rsa -in sa.key -pubout -out sa.pub 2>/dev/null
  openssl genrsa -out apiserver.key 2048 2>/dev/null
  cat >apiserver.cnf <<EOF
[req]
distinguished_name = req_distinguished_name
req_extensions = v3_req
prompt = no
[req_distinguished_name]
CN = kube-apiserver
[v3_req]
subjectAltName = IP:127.0.0.1,DNS:localhost,DNS:kubernetes,DNS:kubernetes.default
EOF
  openssl req -new -key apiserver.key -out apiserver.csr -config apiserver.cnf 2>/dev/null
  openssl x509 -req -in apiserver.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out apiserver.crt -days 7 -extensions v3_req -extfile apiserver.cnf 2>/dev/null
  openssl genrsa -out admin.key 2048 2>/dev/null
  openssl req -new -key admin.key -subj "/CN=admin/O=system:masters" -out admin.csr 2>/dev/null
  openssl x509 -req -in admin.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out admin.crt -days 7 2>/dev/null
  chmod 644 /etc/xetcd-k8s/*.crt /etc/xetcd-k8s/*.key /etc/xetcd-k8s/*.pub
fi

cat >/etc/xetcd-k8s/admin.kubeconfig <<EOF
apiVersion: v1
kind: Config
clusters:
- name: xetcd-ha
  cluster:
    certificate-authority: /etc/xetcd-k8s/ca.crt
    server: https://127.0.0.1:6443
contexts:
- name: xetcd-ha
  context:
    cluster: xetcd-ha
    user: admin
current-context: xetcd-ha
users:
- name: admin
  user:
    client-certificate: /etc/xetcd-k8s/admin.crt
    client-key: /etc/xetcd-k8s/admin.key
EOF

echo "=== [3/4] Starting kube-apiserver, controller-manager, scheduler, kwok on 3-AZ HA Raft x-etcd ==="
cat >/etc/systemd/system/xetcd-kube-apiserver.service <<EOF
[Unit]
Description=kube-apiserver v1.37.2 on 3-AZ HA Raft x-etcd
After=x-etcd-main.service x-etcd-leases.service
[Service]
ExecStart=/opt/k8s/bin/kube-apiserver \
  --etcd-servers=http://127.0.0.1:14001 \
  --etcd-servers-overrides=coordination.k8s.io/leases#http://127.0.0.1:14003 \
  --bind-address=127.0.0.1 \
  --secure-port=6443 \
  --service-cluster-ip-range=10.96.0.0/16 \
  --tls-cert-file=/etc/xetcd-k8s/apiserver.crt \
  --tls-private-key-file=/etc/xetcd-k8s/apiserver.key \
  --client-ca-file=/etc/xetcd-k8s/ca.crt \
  --service-account-key-file=/etc/xetcd-k8s/sa.pub \
  --service-account-signing-key-file=/etc/xetcd-k8s/sa.key \
  --service-account-issuer=https://kubernetes.default.svc \
  --authorization-mode=RBAC \
  --max-requests-inflight=3000 \
  --max-mutating-requests-inflight=1500 \
  --watch-cache=true
Restart=always
LimitNOFILE=1048576
[Install]
WantedBy=multi-user.target
EOF

cat >/etc/systemd/system/xetcd-kube-controller-manager.service <<EOF
[Unit]
Description=kube-controller-manager v1.37.2
After=xetcd-kube-apiserver.service
[Service]
ExecStart=/opt/k8s/bin/kube-controller-manager \
  --kubeconfig=/etc/xetcd-k8s/admin.kubeconfig \
  --leader-elect=true \
  --kube-api-qps=500 \
  --kube-api-burst=1000 \
  --concurrent-deployment-syncs=50 \
  --concurrent-replicaset-syncs=50 \
  --concurrent-statefulset-syncs=50 \
  --concurrent-gc-syncs=50 \
  --node-monitor-grace-period=40s \
  --service-account-private-key-file=/etc/xetcd-k8s/sa.key \
  --root-ca-file=/etc/xetcd-k8s/ca.crt
Restart=always
LimitNOFILE=1048576
[Install]
WantedBy=multi-user.target
EOF

cat >/etc/xetcd-k8s/scheduler-config.yaml <<EOF
apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
clientConnection:
  kubeconfig: /etc/xetcd-k8s/admin.kubeconfig
  qps: 1000
  burst: 2000
leaderElection:
  leaderElect: true
percentageOfNodesToScore: 5
EOF

cat >/etc/systemd/system/xetcd-kube-scheduler.service <<EOF
[Unit]
Description=kube-scheduler v1.37.2
After=xetcd-kube-apiserver.service
[Service]
ExecStart=/opt/k8s/bin/kube-scheduler --config=/etc/xetcd-k8s/scheduler-config.yaml
Restart=always
LimitNOFILE=1048576
[Install]
WantedBy=multi-user.target
EOF

cat >/etc/xetcd-k8s/kwok-stages.yaml <<'EOF'
apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: node-initialize
spec:
  resourceRef:
    apiGroup: v1
    kind: Node
  selector:
    matchExpressions:
    - key: .status.conditions
      operator: DoesNotExist
  next:
    statusTemplate: |
      {{ $now := Now }}
      addresses:
      - address: 10.200.0.1
        type: InternalIP
      allocatable:
        cpu: 64
        memory: 256Gi
        pods: 110
      capacity:
        cpu: 64
        memory: 256Gi
        pods: 110
      conditions:
      - lastHeartbeatTime: {{ $now | Quote }}
        lastTransitionTime: {{ $now | Quote }}
        message: kubelet is posting ready status
        reason: KubeletReady
        status: "True"
        type: Ready
      phase: Running
---
apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: node-heartbeat-with-lease
spec:
  resourceRef:
    apiGroup: v1
    kind: Node
  selector:
    matchExpressions:
    - key: .status.phase
      operator: In
      values:
      - Running
  next:
    statusTemplate: |
      {{ $now := Now }}
      conditions:
      - lastHeartbeatTime: {{ $now | Quote }}
        lastTransitionTime: {{ $now | Quote }}
        message: kubelet is posting ready status
        reason: KubeletReady
        status: "True"
        type: Ready
---
apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: pod-ready
spec:
  resourceRef:
    apiGroup: v1
    kind: Pod
  selector:
    matchExpressions:
    - key: .metadata.deletionTimestamp
      operator: DoesNotExist
    - key: .status.podIP
      operator: DoesNotExist
    - key: .spec.nodeName
      operator: Exists
  next:
    statusTemplate: |
      {{ $now := Now }}
      conditions:
      - lastTransitionTime: {{ $now | Quote }}
        status: "True"
        type: Initialized
      - lastTransitionTime: {{ $now | Quote }}
        status: "True"
        type: Ready
      - lastTransitionTime: {{ $now | Quote }}
        status: "True"
        type: ContainersReady
      - lastTransitionTime: {{ $now | Quote }}
        status: "True"
        type: PodScheduled
      containerStatuses:
      {{ range .spec.containers }}
      - image: {{ .image | Quote }}
        name: {{ .name | Quote }}
        ready: true
        restartCount: 0
        started: true
        state:
          running:
            startedAt: {{ $now | Quote }}
      {{ end }}
      hostIP: {{ NodeIPWith .spec.nodeName | Quote }}
      podIP: {{ PodIPWith .spec.nodeName (or .spec.hostNetwork false) (or .metadata.uid "") (or .metadata.name "") (or .metadata.namespace "") | Quote }}
      phase: Running
      startTime: {{ $now | Quote }}
---
apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: pod-delete
spec:
  resourceRef:
    apiGroup: v1
    kind: Pod
  selector:
    matchExpressions:
    - key: .metadata.deletionTimestamp
      operator: Exists
  next:
    delete: true
EOF

cat >/etc/systemd/system/xetcd-kwok.service <<EOF
[Unit]
Description=KWOK v0.8.0 controller
After=xetcd-kube-apiserver.service
[Service]
ExecStart=/opt/k8s/bin/kwok \
  --kubeconfig=/etc/xetcd-k8s/admin.kubeconfig \
  --manage-all-nodes=true \
  --config=/etc/xetcd-k8s/kwok-stages.yaml \
  --node-lease-duration-seconds=40
Restart=always
LimitNOFILE=1048576
[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now xetcd-kube-apiserver
for i in $(seq 1 60); do
  if curl -kfsS https://127.0.0.1:6443/readyz >/dev/null 2>&1; then
    echo "kube-apiserver v1.37.2 /readyz OK on 3-AZ HA Raft x-etcd!"
    break
  fi
  sleep 1
done
systemctl enable --now xetcd-kube-controller-manager xetcd-kube-scheduler xetcd-kwok
sleep 3
/opt/k8s/bin/kubectl --kubeconfig=/etc/xetcd-k8s/admin.kubeconfig get ns,lease -A 2>&1
echo "=== [4/4] Control plane + KWOK v0.8.0 READY ==="

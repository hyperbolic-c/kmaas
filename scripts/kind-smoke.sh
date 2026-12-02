#!/usr/bin/env bash
set -euo pipefail

CTRL_PID=""
MGR_PID=""
SA_KUBECONFIG="$(mktemp /tmp/maas-manager-sa.XXXXXX.kubeconfig)"
CTRL_LOG="$(mktemp /tmp/maas-controller.XXXXXX.log)"
MGR_LOG="$(mktemp /tmp/maas-manager.XXXXXX.log)"

cleanup() {
  local exit_code=$?
  if [[ -n "${MGR_PID}" ]]; then
    kill "${MGR_PID}" 2>/dev/null || true
    wait "${MGR_PID}" 2>/dev/null || true
  fi
  if [[ -n "${CTRL_PID}" ]]; then
    kill "${CTRL_PID}" 2>/dev/null || true
    wait "${CTRL_PID}" 2>/dev/null || true
  fi
  if [[ ${exit_code} -ne 0 ]]; then
    echo "=== maas-controller log ==="
    cat "${CTRL_LOG}" || true
    echo "=== maas-manager log ==="
    cat "${MGR_LOG}" || true
  fi
  rm -f "${SA_KUBECONFIG}" "${CTRL_LOG}" "${MGR_LOG}"
  exit "${exit_code}"
}
trap cleanup EXIT

echo "[1/6] Applying deploy manifests to real kind cluster..."
kubectl create namespace maas-system --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic maas-controller-auth -n maas-system \
  --from-literal=token=smoke-admin-token --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic maas-manager-auth -n maas-system \
  --from-literal=token=smoke-mgr-token --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/maas-controller.yaml
kubectl apply -f deploy/maas-manager.yaml

echo "[2/6] Verifying least-privilege RBAC for system:serviceaccount:maas-system:maas-manager..."
SA="system:serviceaccount:maas-system:maas-manager"
assert_can_i() {
  local want="$1"
  shift
  local got
  got="$(kubectl auth can-i --as="${SA}" "$@" || true)"
  if [[ "${got}" != "${want}" ]]; then
    echo "RBAC check failed for ($*): expected '${want}', got '${got}'"
    exit 1
  fi
}

# Allowed permissions
assert_can_i yes get nodes
assert_can_i yes patch nodes
assert_can_i yes patch nodes/status
assert_can_i yes list pods --all-namespaces
assert_can_i yes list daemonsets.apps --all-namespaces
assert_can_i yes create clusterroles.rbac.authorization.k8s.io
assert_can_i yes create clusterrolebindings.rbac.authorization.k8s.io
assert_can_i yes create daemonsets.apps -n kube-system
assert_can_i yes delete daemonsets.apps -n kube-system
assert_can_i yes create serviceaccounts -n kube-system
assert_can_i yes create configmaps -n kube-system
assert_can_i yes delete pods -n kube-system

# Denied permissions (least-privilege guards)
assert_can_i no delete pods -n default
assert_can_i no create daemonsets.apps -n default
assert_can_i no create secrets -n kube-system
echo "RBAC checks passed."

echo "[3/6] Building kubeconfig authenticated as maas-manager ServiceAccount..."
SA_TOKEN="$(kubectl create token maas-manager -n maas-system --duration=15m)"
CURRENT_CTX="$(kubectl config current-context)"
CLUSTER_NAME="$(kubectl config view -o jsonpath="{.contexts[?(@.name=='${CURRENT_CTX}')].context.cluster}")"
API_SERVER="$(kubectl config view -o jsonpath="{.clusters[?(@.name=='${CLUSTER_NAME}')].cluster.server}")"
CA_DATA="$(kubectl config view --raw -o jsonpath="{.clusters[?(@.name=='${CLUSTER_NAME}')].cluster.certificate-authority-data}")"

cat > "${SA_KUBECONFIG}" <<EOF
apiVersion: v1
kind: Config
clusters:
- name: kind
  cluster:
    server: ${API_SERVER}
    certificate-authority-data: ${CA_DATA}
contexts:
- name: maas-manager
  context:
    cluster: kind
    user: maas-manager
current-context: maas-manager
users:
- name: maas-manager
  user:
    token: ${SA_TOKEN}
EOF

echo "[4/6] Starting maas-controller and registering kind-smoke cluster..."
./bin/maas-controller \
  --listen-addr=127.0.0.1:18080 \
  --auth-token=smoke-admin-token >"${CTRL_LOG}" 2>&1 &
CTRL_PID=$!

for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18080/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
curl -fsS http://127.0.0.1:18080/healthz >/dev/null

curl -fsS -X POST http://127.0.0.1:18080/api/v1/clusters \
  -H "Authorization: Bearer smoke-admin-token" \
  -H "Content-Type: application/json" \
  -d '{"clusterId":"kind-smoke","managerUrl":"http://127.0.0.1:18081","authToken":"smoke-mgr-token"}' >/dev/null

echo "[5/6] Starting maas-manager with real ServiceAccount kubeconfig and verifying default passthrough plugin bootstrap..."
./bin/maas-manager \
  --kubeconfig="${SA_KUBECONFIG}" \
  --listen-addr=127.0.0.1:18081 \
  --cluster-id=kind-smoke \
  --controller-url=http://127.0.0.1:18080 \
  --auth-token=smoke-mgr-token \
  --requeue-interval=1s >"${MGR_LOG}" 2>&1 &
MGR_PID=$!

for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18081/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
curl -fsS http://127.0.0.1:18081/healthz >/dev/null

# Wait for bootstrap to create ServiceAccount + DaemonSet on the real K8s API server.
for _ in $(seq 1 30); do
  if kubectl get ds -n kube-system nvidia-device-plugin-daemonset >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

kubectl get sa -n kube-system nvidia-device-plugin >/dev/null
kubectl get ds -n kube-system nvidia-device-plugin-daemonset >/dev/null

MANAGED_BY="$(kubectl get ds -n kube-system nvidia-device-plugin-daemonset -o jsonpath='{.metadata.labels.app\.kubernetes\.io/managed-by}')"
FAIL_INIT="$(kubectl get ds -n kube-system nvidia-device-plugin-daemonset -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="FAIL_ON_INIT_ERROR")].value}')"
EXCLUDED_KEY="$(kubectl get ds -n kube-system nvidia-device-plugin-daemonset -o jsonpath='{.spec.template.spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].key}')"

if [[ "${MANAGED_BY}" != "maas-manager" || "${FAIL_INIT}" != "false" || "${EXCLUDED_KEY}" != "maas.sangfor.com/gpu-mode" ]]; then
  echo "Unexpected bootstrapped DaemonSet fields: managedBy=${MANAGED_BY} failInit=${FAIL_INIT} excludedKey=${EXCLUDED_KEY}"
  kubectl get ds -n kube-system nvidia-device-plugin-daemonset -o yaml
  exit 1
fi

# Verify callback delivered passthrough bootstrap status to maas-controller.
PT_STATUS=""
for _ in $(seq 1 30); do
  PT_STATUS="$(curl -fsS -H "Authorization: Bearer smoke-admin-token" \
    http://127.0.0.1:18080/api/v1/clusters/kind-smoke/passthrough-plugin 2>/dev/null || true)"
  if [[ -n "${PT_STATUS}" ]] && echo "${PT_STATUS}" | grep -q '"managedByMaas":true'; then
    break
  fi
  sleep 1
done
echo "Controller passthrough bootstrap status: ${PT_STATUS}"
echo "${PT_STATUS}" | grep -q '"managedByMaas":true'

echo "[6/6] Verifying non-NVIDIA kind node switch terminates safely with NonNvidiaGPU..."
NODE_NAME="$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')"
curl -fsS -X POST "http://127.0.0.1:18080/api/v1/clusters/kind-smoke/nodes/${NODE_NAME}/gpu-mode" \
  -H "Authorization: Bearer smoke-admin-token" \
  -H "Content-Type: application/json" \
  -d '{"targetMode":"vgpu"}' >/dev/null

SW_STATUS=""
for _ in $(seq 1 30); do
  SW_STATUS="$(curl -fsS -H "Authorization: Bearer smoke-admin-token" \
    "http://127.0.0.1:18080/api/v1/clusters/kind-smoke/nodes/${NODE_NAME}/gpu-mode" 2>/dev/null || true)"
  if echo "${SW_STATUS}" | grep -q '"reason":"NonNvidiaGPU"'; then
    break
  fi
  sleep 0.5
done
echo "Non-NVIDIA switch status: ${SW_STATUS}"
echo "${SW_STATUS}" | grep -q '"phase":"Terminated"'
echo "${SW_STATUS}" | grep -q '"reason":"NonNvidiaGPU"'

echo "All kind smoke checks passed!"

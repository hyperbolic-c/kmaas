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

echo "[1/7] Applying CRD and deploy manifests to real kind cluster..."
kubectl create namespace maas-system --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic maas-controller-auth -n maas-system \
  --from-literal=token=smoke-admin-token --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic maas-manager-auth -n maas-system \
  --from-literal=token=smoke-mgr-token --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/crd/devicestackstates.maas.sangfor.com.yaml
kubectl wait --for=condition=Established crd/devicestackstates.maas.sangfor.com --timeout=30s
kubectl apply -f deploy/maas-controller.yaml
kubectl apply -f deploy/maas-manager.yaml
kubectl apply -f deploy/maas-agent.yaml

echo "[2/7] Verifying least-privilege RBAC for system:serviceaccount:maas-system:maas-manager..."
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
assert_can_i yes create tokenreviews.authentication.k8s.io
assert_can_i yes create daemonsets.apps -n kube-system
assert_can_i yes delete daemonsets.apps -n kube-system
assert_can_i yes create serviceaccounts -n kube-system
assert_can_i yes create configmaps -n kube-system
assert_can_i yes delete pods -n kube-system
assert_can_i yes create configmaps -n maas-system
assert_can_i yes create devicestackstates.maas.sangfor.com -n maas-system
assert_can_i yes update devicestackstates.maas.sangfor.com --subresource=status -n maas-system

# Denied permissions (least-privilege guards)
assert_can_i no delete pods -n default
assert_can_i no create daemonsets.apps -n default
assert_can_i no create secrets -n kube-system
echo "RBAC checks passed."

echo "[3/7] Building kubeconfig authenticated as maas-manager ServiceAccount..."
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

echo "[4/7] Starting maas-controller and registering kind-smoke cluster..."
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

echo "[5/7] Starting maas-manager with real ServiceAccount kubeconfig and verifying default passthrough plugin bootstrap..."
./bin/maas-manager \
  --kubeconfig="${SA_KUBECONFIG}" \
  --listen-addr=127.0.0.1:18081 \
  --cluster-id=kind-smoke \
  --controller-url=http://127.0.0.1:18080 \
  --auth-token=smoke-mgr-token \
  --agent-auth-token=smoke-agent-token \
  --requeue-interval=1s >"${MGR_LOG}" 2>&1 &
MGR_PID=$!

for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18081/readyz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
curl -fsS http://127.0.0.1:18081/readyz >/dev/null

# Verify C1 auth separation: agent token MUST be rejected with 401 on admin routes.
ADMIN_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:18081/api/v1/plugin-upgrade \
  -H 'Authorization: Bearer smoke-agent-token' -H 'Content-Type: application/json' -d '{}')"
if [[ "${ADMIN_CODE}" != "401" ]]; then
  echo "Expected 401 when agent token calls admin route /api/v1/plugin-upgrade, got ${ADMIN_CODE}"
  exit 1
fi

# Verify L3 CRD structural schema rejects DeviceStackState missing required spec.
if kubectl apply --dry-run=server -f - >/dev/null 2>&1 <<'EOF'
apiVersion: maas.sangfor.com/v1alpha1
kind: DeviceStackState
metadata:
  name: invalid-missing-spec
  namespace: maas-system
EOF
then
  echo "Expected API server to reject DeviceStackState missing spec"
  exit 1
fi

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

echo "[6/7] Verifying maas-agent hardware report -> ConfigMap match -> c86-hygon DS & DeviceStackState CRD..."
NODE_NAME="$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')"
FAKE_HOST_DIR="$(mktemp -d /tmp/maas-agent-c86-hygon.XXXXXX)"
mkdir -p "${FAKE_HOST_DIR}/proc/sys/kernel" "${FAKE_HOST_DIR}/sys/bus/pci/devices/0000:08:00.0" "${FAKE_HOST_DIR}/dev" "${FAKE_HOST_DIR}/etc"
printf 'vendor_id\t: HygonGenuine\nmodel name\t: Hygon C86 7390\n' > "${FAKE_HOST_DIR}/proc/cpuinfo"
printf '6.6.0-kind-smoke\n' > "${FAKE_HOST_DIR}/proc/sys/kernel/osrelease"
printf 'PRETTY_NAME="Kind Smoke OS"\n' > "${FAKE_HOST_DIR}/etc/os-release"
printf '0x1d94\n' > "${FAKE_HOST_DIR}/sys/bus/pci/devices/0000:08:00.0/vendor"
printf '0x53b7\n' > "${FAKE_HOST_DIR}/sys/bus/pci/devices/0000:08:00.0/device"
printf '0x038000\n' > "${FAKE_HOST_DIR}/sys/bus/pci/devices/0000:08:00.0/class"

./bin/maas-agent \
  --once \
  --cluster-id=kind-smoke \
  --node-name="${NODE_NAME}" \
  --manager-url=http://127.0.0.1:18081 \
  --auth-token=smoke-agent-token \
  --proc-root="${FAKE_HOST_DIR}/proc" \
  --sysfs-root="${FAKE_HOST_DIR}/sys" \
  --dev-root="${FAKE_HOST_DIR}/dev" \
  --etc-root="${FAKE_HOST_DIR}/etc" \
  --arch-override=c86
rm -rf "${FAKE_HOST_DIR}"

for _ in $(seq 1 30); do
  if kubectl get dss -n maas-system "${NODE_NAME}" -o jsonpath='{.status.profilesSummary}' 2>/dev/null | grep -q 'c86-hygon'; then
    break
  fi
  sleep 1
done

kubectl get configmap -n maas-system maas-device-stack-config >/dev/null
kubectl get ds -n kube-system hygon-dcu-device-plugin >/dev/null
kubectl get dss -n maas-system "${NODE_NAME}"
DSS_PROFILE="$(kubectl get dss -n maas-system "${NODE_NAME}" -o jsonpath='{.status.profilesSummary}')"
DSS_ARCH="$(kubectl get dss -n maas-system "${NODE_NAME}" -o jsonpath='{.status.hardware.arch}')"
NODE_PROFILE_LBL="$(kubectl get node "${NODE_NAME}" -o jsonpath='{.metadata.labels.maas\.sangfor\.com/profile-c86-hygon}')"
if [[ "${DSS_PROFILE}" != "c86-hygon" || "${DSS_ARCH}" != "c86" || "${NODE_PROFILE_LBL}" != "true" ]]; then
  echo "Unexpected DeviceStackState or node labels: profile=${DSS_PROFILE} arch=${DSS_ARCH} label=${NODE_PROFILE_LBL}"
  kubectl get dss -n maas-system "${NODE_NAME}" -o yaml
  exit 1
fi

echo "[7/7] Verifying non-NVIDIA kind node switch terminates safely with NonNvidiaGPU..."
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

echo "[8/8] Verifying pull-sync mode (maas-controller --mode=pull <-> maas-manager --sync-mode=http-pull) on real kind cluster..."
kill "${MGR_PID}" 2>/dev/null || true
wait "${MGR_PID}" 2>/dev/null || true
MGR_PID=""
kill "${CTRL_PID}" 2>/dev/null || true
wait "${CTRL_PID}" 2>/dev/null || true
CTRL_PID=""

./bin/maas-controller \
  --mode=pull \
  --listen-addr=127.0.0.1:18082 \
  --auth-token=smoke-pull-token >"${CTRL_LOG}" 2>&1 &
CTRL_PID=$!

for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18082/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

./bin/maas-manager \
  --kubeconfig="${SA_KUBECONFIG}" \
  --listen-addr=127.0.0.1:18083 \
  --cluster-id=kind-pull-smoke \
  --controller-url=http://127.0.0.1:18082 \
  --sync-mode=http-pull \
  --sync-interval=1s \
  --auth-token=smoke-pull-token \
  --agent-auth-token=smoke-agent-token \
  --requeue-interval=1s >"${MGR_LOG}" 2>&1 &
MGR_PID=$!

for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18083/readyz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

# Write custom extension plugin config & node switch task into pull-mode controller.
curl -fsS -X PUT "http://127.0.0.1:18082/api/v1/clusters/kind-pull-smoke/plugins/custom-vnpu/config" \
  -H "Authorization: Bearer smoke-pull-token" \
  -H "Content-Type: application/json" \
  -d '{"template":"vir04"}' >/dev/null

curl -fsS -X POST "http://127.0.0.1:18082/api/v1/clusters/kind-pull-smoke/nodes/${NODE_NAME}/gpu-mode" \
  -H "Authorization: Bearer smoke-pull-token" \
  -H "Content-Type: application/json" \
  -d '{"taskId":"pull-smoke-task-1","targetMode":"vgpu"}' >/dev/null

PULL_SW_STATUS=""
for _ in $(seq 1 30); do
  PULL_SW_STATUS="$(curl -fsS -H "Authorization: Bearer smoke-pull-token" \
    "http://127.0.0.1:18082/api/v1/clusters/kind-pull-smoke/nodes/${NODE_NAME}/gpu-mode" 2>/dev/null || true)"
  if echo "${PULL_SW_STATUS}" | grep -q '"reason":"NonNvidiaGPU"'; then
    break
  fi
  sleep 0.5
done
echo "Pull-sync switch status: ${PULL_SW_STATUS}"
echo "${PULL_SW_STATUS}" | grep -q '"taskId":"pull-smoke-task-1"'
echo "${PULL_SW_STATUS}" | grep -q '"phase":"Terminated"'
echo "${PULL_SW_STATUS}" | grep -q '"reason":"NonNvidiaGPU"'

# Verify desired-state pull endpoint supports revision 304 short-circuit.
DESIRED_REV="$(curl -fsS -H "Authorization: Bearer smoke-pull-token" \
  "http://127.0.0.1:18082/api/v1/clusters/kind-pull-smoke/desired-state" | python3 -c 'import json,sys; print(json.load(sys.stdin)["revision"])')"
NOT_MOD_CODE="$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer smoke-pull-token" \
  "http://127.0.0.1:18082/api/v1/clusters/kind-pull-smoke/desired-state?lastRevision=${DESIRED_REV}")"
if [[ "${NOT_MOD_CODE}" != "304" ]]; then
  echo "Expected HTTP 304 for unchanged desired-state revision ${DESIRED_REV}, got ${NOT_MOD_CODE}"
  exit 1
fi

echo "All kind smoke checks (http-push + pull-sync) passed!"

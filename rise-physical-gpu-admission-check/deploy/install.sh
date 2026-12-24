#!/usr/bin/env bash
# Install the RISE physical-GPU AdmissionCheck (cluster-admin kubeconfig required).
# Usage: KUBECONFIG=/path/to/admin.kubeconfig ./install.sh
set -euo pipefail
cd "$(dirname "$0")"
NS=kueue-system

if ! kubectl -n "$NS" get secret tcr-registry >/dev/null 2>&1; then
  echo "secret tcr-registry not found in $NS, copying from rise-training"
  kubectl get secret tcr-registry -n rise-training -o json \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); m=d["metadata"]; [m.pop(k,None) for k in ("namespace","resourceVersion","uid","creationTimestamp","ownerReferences","annotations","labels","managedFields")]; print(json.dumps(d))' \
    | kubectl -n "$NS" apply -f -
fi

kubectl apply -f workload-priority-classes.yaml
kubectl apply -f 01-controller.yaml
kubectl apply -f 02-admissioncheck.yaml
kubectl -n "$NS" rollout status deploy/kueue-gpu-admission-check --timeout=180s
kubectl -n "$NS" logs deploy/kueue-gpu-admission-check --tail=20 || true

echo "Attaching admission check to ClusterQueue rise-training"
kubectl patch clusterqueue rise-training --type=merge --patch-file 03-clusterqueue-attach-patch.yaml
kubectl get clusterqueue rise-training -o jsonpath='{.spec.admissionChecksStrategy}'; echo
kubectl get admissioncheck rise-physical-gpu-check

#!/usr/bin/env bash
# Runs WikiPulse on a local Kubernetes cluster (kind = Kubernetes in Docker).
# Needs: brew install kind kubectl
set -euo pipefail
cd "$(dirname "$0")/.."
K="kubectl --context kind-wikipulse"
kind get clusters 2>/dev/null | grep -qx wikipulse || kind create cluster --name wikipulse --wait 120s
docker build -q -t wikipulse:local .
kind load docker-image wikipulse:local --name wikipulse
# metrics-server feeds the autoscaler; kind's kubelets use self-signed certificates.
$K apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.9.1/components.yaml >/dev/null
$K -n kube-system get deploy metrics-server -o yaml | grep -q kubelet-insecure-tls ||
  $K -n kube-system patch deploy metrics-server --type json -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' >/dev/null
$K apply -f deploy/k8s/namespace.yaml
# A random password, created once and never written to the repo.
$K -n wikipulse get secret wikipulse-db >/dev/null 2>&1 ||
  $K -n wikipulse create secret generic wikipulse-db --from-literal=password="$(openssl rand -hex 16)"
$K apply -k deploy/k8s
for r in statefulset/redpanda statefulset/postgres deploy/redis statefulset/ingester deploy/processor deploy/store deploy/api; do
  $K -n wikipulse rollout status "$r" --timeout 300s
done
echo "Open the site:  kubectl --context kind-wikipulse -n wikipulse port-forward svc/api 8088:80   then http://localhost:8088"

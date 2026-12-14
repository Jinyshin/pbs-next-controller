#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$(readlink -f "$0")")"

export PATH=/usr/local/bin:/opt/pbs/bin:$PATH
export PBS_TOKEN_FILE=/root/pbsworks.jwt

ADMIN=/etc/rancher/k3s/k3s.yaml
CONTROLLER=/root/pbs-next-controller.kubeconfig
NS=pbs-next
LABEL=pbs-next-demo=live

k() {
    kubectl --kubeconfig="$ADMIN" "$@"
}

submit_pod() {
    local name=$1
    local cpu=$2
    local duration=$3

    k create -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $name
  namespace: $NS
  labels:
    pbs-next.io/managed: "true"
    pbs-next-demo: live
spec:
  schedulingGates:
    - name: pbs-next.io/allocation
  restartPolicy: Never
  activeDeadlineSeconds: 300
  containers:
    - name: compute
      image: busybox:1.36
      command: ["sleep", "$duration"]
      resources:
        requests:
          cpu: "$cpu"
          memory: "128Mi"
        limits:
          cpu: "$cpu"
          memory: "128Mi"
EOF
}

status() {
    echo "===== Kubernetes Pods ====="
    k get pods -n "$NS" -l "$LABEL" -o wide

    echo
    echo "===== PBS NEXT Allocations ====="

    local ids=()
    for uid in $(k get pods -n "$NS" -l "$LABEL" \
        -o jsonpath='{.items[*].metadata.uid}'); do
        ids+=("pod-$uid")
    done

    if ((${#ids[@]})); then
        k get allocations -n "$NS" "${ids[@]}" --ignore-not-found
    fi

    echo
    echo "===== PBS Jobs ====="
    qstat -s
}

case "${1:-help}" in

    start)
        if pgrep -x k8s-controller >/dev/null; then
            echo "Controller is already running."
            exit 1
        fi

        export KUBECONFIG="$CONTROLLER"

        kubectl auth whoami >/dev/null

        go run ./cmd/pbs-next-controller jobs list

        exec go run ./cmd/k8s-controller \
            --resource-sync-interval=5s
        ;;

    submit)
        CPU=${2:-1}
        DURATION=${3:-120}

        if [[ ! "$CPU" =~ ^[1-8]$ ]]; then
            echo "CPU must be between 1 and 8."
            exit 1
        fi

        if [[ ! "$DURATION" =~ ^[1-9][0-9]{0,2}$ ]] ||
           (( DURATION > 240 )); then
            echo "Duration must be between 1 and 240 seconds."
            exit 1
        fi

        NAME="demo-$(date +%s%N)"

        echo "===== Job Submission ====="
        echo "Pod      : $NAME"
        echo "CPU      : $CPU"
        echo "Duration : ${DURATION}s"
        echo "Scheduler: PBS"
        echo "Worker   : Auto allocation"

        submit_pod "$NAME" "$CPU" "$DURATION"
        ;;

    status)
        status
        ;;

    watch)
        while true; do
            clear
            date
            echo
            status
            sleep 2
        done
        ;;

    resources)
        export KUBECONFIG="$ADMIN"
        go run ./cmd/resource-tracker
        ;;

    clean)
        for pod in $(k get pods -n "$NS" -l "$LABEL" -o name); do
            phase=$(k get "$pod" -n "$NS" -o jsonpath='{.status.phase}')
            uid=$(k get "$pod" -n "$NS" -o jsonpath='{.metadata.uid}')
            released=$(k get allocation "pod-$uid" -n "$NS" \
                --ignore-not-found -o jsonpath='{.status.phase}')

            if [[ "$phase" != Succeeded && "$phase" != Failed ]]; then
                echo "$pod is still active."
                exit 1
            fi

            if [[ "$released" != Released ]]; then
                echo "$pod: PBS release not confirmed."
                exit 1
            fi
        done

        k delete pods -n "$NS" -l "$LABEL"
        ;;

    token)
        umask 077
        tmp=$(mktemp /root/pbs-next-token.XXXXXX)
        trap 'rm -f "$tmp"' EXIT

        k create token pbs-next-controller \
            -n "$NS" --duration=24h > "$tmp"

        mv "$tmp" /root/pbs-next-controller.token

        kubectl --kubeconfig="$CONTROLLER" auth whoami
        ;;

    *)
        echo "Usage: $0 {start|submit|status|watch|resources|clean|token}"
        ;;
esac

# T04 · PBS 관리 Pod의 CPU·메모리 제한

단일 Pod에서는 컨테이너의 cgroup 제한을, 다중 Pod에서는 CPU 총량에 따른 대기와 재할당을 확인한다.

## 사전 조건

- 저장소 루트에서 전용 클러스터와 pbs-next의 자동 Gate 주입, Controller 동작을 확인한다.
- kubectl exec 권한과 cgroup v2가 필요하다. CPU 부하 및 의도적인 메모리 초과가 발생한다.
- 다중 Pod 테스트는 8 CPU Worker 한 대만 PBS 배치 후보인 환경에서 진행한다. 다른 Worker도 후보이면 C가 그곳에서 실행될 수 있다.
- 고정 이름이 이미 있으면 중단한다. 각 테스트의 전체 PBS Job ID와 Pod UID를 기록한다.

```bash
kubectl config current-context
kubectl -n pbs-next get pods -o wide
pbsnodes -av
qstat
```

## 1. 단일 Pod CPU 상한

single 예제는 generateName을 사용한다. 같은 셸에서 생성한 이름을 보관한다.

```bash
cpu=$(kubectl create -f examples/t04/single/cpu.yaml -o name)
kubectl -n pbs-next wait --for=condition=Ready "$cpu" --timeout=90s
```

Ready 확인 후 120초의 실행 시간 안에 측정한다.

```bash
kubectl -n pbs-next exec "$cpu" -- sh -c '
cd /sys/fs/cgroup || exit 1
cat cpu.max memory.max cpuset.cpus.effective
cat /proc/uptime cpu.stat
for i in 1 2 3 4; do timeout 10 yes >/dev/null & done
wait
cat /proc/uptime cpu.stat'
```

- cpu.max의 quota / period가 2이고 memory.max는 134217728 바이트인지 확인한다.
- 평균 CPU는 usage_usec 증가량 / (uptime 첫 값의 증가량 × 1000000)이다.
- 여유 있는 노드에서 약 2 CPU로 제한되고 nr_throttled가 증가하는지 본다. CPU 번호 독점 여부는 별도다.

```bash
kubectl -n pbs-next delete "$cpu" --timeout=90s
```

## 2. 단일 Pod 메모리 초과

```bash
oom=$(kubectl create -f examples/t04/single/oom.yaml -o name)
kubectl -n pbs-next get "$oom" -o jsonpath='{.status.containerStatuses[0].state.terminated.reason}{"\n"}'
kubectl -n pbs-next get allocations
```

컨테이너 시작 10초 후 메모리 기반 볼륨에 160 MiB 쓰기를 시도한다.
종료 사유가 나타날 때까지 조회한다. 128 MiB 제한에서 OOMKilled와 해당 Allocation의 Released를 모두 확인한다.
Failed만으로는 판정하지 않는다.

```bash
kubectl -n pbs-next delete "$oom" --timeout=90s
```

## 3. 다중 Pod 2+2+N

```bash
kubectl create -f examples/t04/multi/ab.yaml
kubectl -n pbs-next get pods -l test-run=jiny-t04-multi -o wide
```

A와 B가 같은 Worker에서 Running이고 합계 4 CPU를 할당받은 뒤 C를 한 종류씩 생성한다.
C의 이름은 모두 같다. **각 행을 마친 뒤 기존 C를 삭제하고 반환을 확인한 다음** 다음 행을 진행한다.

| 실행 명령 | 합계 | 확인할 결과 |
|---|---|---|
| `kubectl create -f examples/t04/multi/c-2.yaml` | 6 | 세 Pod가 같은 Worker에서 실행, 잔여 2 |
| `kubectl create -f examples/t04/multi/c-4.yaml` | 8 | 세 Pod가 같은 Worker에서 실행, 잔여 0 |
| `kubectl create -f examples/t04/multi/c-5.yaml` | 9 | C의 PBS Job은 Q, Pod는 Gate 유지 |

```bash
kubectl -n pbs-next get pods -l test-run=jiny-t04-multi -o wide
kubectl -n pbs-next get allocations
pbsnodes -av
qstat -awsn
```

기본 명령은 sleep이다. 첫 두 경우에 실제 동시 CPU 부하까지 비교하려면 세 Pod가 Running일 때 실행한다.
각 Pod의 출력 첫 줄과 마지막 줄에서 uptime과 usage_usec를 비교한다.

```bash
for p in jiny-multi-a jiny-multi-b jiny-multi-c; do
  kubectl -n pbs-next exec "$p" -- sh -c '
    cd /sys/fs/cgroup || exit 1
    sample() { echo "$1 $(head -n 1 /proc/uptime) $(grep ^usage_usec cpu.stat)"; }
    sample "$1"
    for i in 1 2 3 4 5 6 7 8; do timeout 10 yes >/dev/null & done
    wait
    sample "$1"' sh "$p" &
done
wait
```

마지막 9 CPU 조건에서는 C의 전체 Job ID와 k8s_cpu 부족 메시지를 기록한 후 A만 삭제한다.
같은 C가 R로 전환되고 실제 노드에서 실행되는지 확인한다.

```bash
kubectl -n pbs-next delete pod jiny-multi-a --timeout=90s
qstat -awsn
kubectl -n pbs-next get pods -l test-run=jiny-t04-multi -o wide
```

## 4. 정리

각 행의 C 정리에 첫 명령을 사용한다. 마지막 행을 마친 뒤 B도 삭제한다.
중단했다면 이번 실행에서 생성한 Pod 중 남은 A와 단일 Pod도 정리한다.

```bash
kubectl -n pbs-next delete pod jiny-multi-c --timeout=90s
kubectl -n pbs-next delete pod jiny-multi-b --timeout=90s
kubectl -n pbs-next get allocations
pbsnodes -av
```

각 UID에 해당하는 Allocation의 Released와 PBS 할당량의 시작값 복귀를 확인한다.
테스트를 위해 Worker 후보 구성을 변경했다면 원래 설정으로 복원한다.

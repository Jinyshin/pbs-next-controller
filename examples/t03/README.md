# T03 · Worker의 CPU 여유량과 PBS 예약 비교

PBS Job 실행 중에 DaemonSet이 추가되면 가용 CPU가 줄어든다.
이 변화가 PBS 예약과 Kubernetes Pod 배치에 각각 반영되는지 확인한다.

## 테스트 시나리오

1. 일반 Pod가 PBS 전용 Worker에 배치되지 않는지 확인한다.
2. PBS 관리 Pod A가 worker01에서 실행되는 동안 worker02에 DaemonSet을 배치한다.
3. 두 Worker 모두 가용 CPU가 8개 미만인 상태에서 8 CPU를 요청하는 Pod B를 제출한다.
4. B가 대기하는 이유를 확인하고, DaemonSet 제거 후 같은 B가 실행되는지 확인한다.

## 사전 조건

- 저장소 루트에서 전용 테스트 클러스터를 사용한다. kubectl, qstat, pbsnodes와 kube-system에 DaemonSet을 생성할 권한이 필요하다.
- 두 Worker의 allocatable과 대응 vnode의 k8s_cpu 총량이 각각 8이고 다른 CPU 요청과 PBS 할당이 없는지 확인한다.
- PBS 전용 taint, pbs-next 자동 Gate 주입, Gate 해제 전 CPU 검증이 포함된 Controller를 확인한다.
- 아래 이름이 이미 사용 중이면 중단한다. 각 단계에서 이번에 만든 객체만 정리한다.

```bash
kubectl config current-context
kubectl get nodes -o custom-columns=NODE:.metadata.name,CPU:.status.allocatable.cpu,TAINTS:.spec.taints
kubectl describe node worker02
pbsnodes -av
qstat
```

## 1. 일반 Pod의 배치 확인

```bash
kubectl create -f examples/t03/ordinary.yaml
kubectl -n default get pod jiny-t03-demo-ordinary -o wide
kubectl -n default describe pod jiny-t03-demo-ordinary
```

일반 Pod가 전용 Worker에 배치되지 않아야 한다.
다른 노드에서 실행될 수 있다. Pending이면 이벤트에서 실제 대기 원인을 확인한다.

```bash
kubectl delete -f examples/t03/ordinary.yaml
```

## 2. Pod A 실행 후 DaemonSet 배치

```bash
kubectl create -f examples/t03/a.yaml
kubectl -n pbs-next get pod jiny-t03-demo-a -o wide
```

A가 **worker01에서 Running**이고 해당 vnode에 4 CPU가 할당돼야 한다.
A의 YAML은 Worker를 고정하지 않는다. worker02에 배치되면 이번 비교가 성립하지 않으므로 정리한다.

```bash
kubectl create -f examples/t03/agent.yaml
kubectl -n kube-system rollout status ds/jiny-t03-demo-agent --timeout=90s
kubectl -n kube-system get pods -l app=jiny-t03-demo-agent -o wide
kubectl describe node worker02
pbsnodes -av k8s-worker02
```

DaemonSet이 250m를 요청하면 worker02에는 7.75 CPU가 남는다. PBS가 정수 단위로 할당할 수 있는 양은 7 CPU다.
Controller의 동기화 주기가 지난 후 PBS 총량을 기록한다. A가 종료되기 전에 다음 단계로 진행한다.

## 3. Pod B의 PBS 예약과 Gate 상태 확인

```bash
kubectl create -f examples/t03/b.yaml
kubectl -n pbs-next get pod jiny-t03-demo-b -o wide
kubectl -n pbs-next get pod jiny-t03-demo-b -o jsonpath='{.spec.schedulingGates}{"\n"}'
B=$(kubectl -n pbs-next get pod jiny-t03-demo-b -o jsonpath='{.metadata.annotations.pbs-next\.io/job-id}')
if [ -n "$B" ]; then qstat -awsn "$B"; fi
pbsnodes -av k8s-worker02
```

Job ID가 비면 조회 부분만 반복한다. Scheduler가 검토한 뒤 아래 두 판정을 분리한다.


| 확인 항목           | Gate 검증만 적용한 경우         | 실행 중 동기화 개선 후 목표 |
| --------------- | ----------------------- | ---------------- |
| worker02 PBS 총량 | 8로 남을 수 있음              | 7                |
| B의 PBS Job      | R이면 논리적 초과 예약           | k8s\_cpu 부족으로 Q  |
| B의 Pod          | allocation Gate 유지, 미배치 | 동일               |


Pod가 Pending이어도 Gate가 사라졌다면 Controller의 차단을 입증하지 못한다.
B가 Q이면 다른 대기 사유도 확인한다.

## 4. DaemonSet 제거 후 Pod B 실행 확인 및 정리

```bash
kubectl delete -f examples/t03/agent.yaml
kubectl -n kube-system get pods -l app=jiny-t03-demo-agent
pbsnodes -av k8s-worker02
qstat -awsn "$B"
kubectl -n pbs-next get pod jiny-t03-demo-b -o wide
```

DaemonSet Pod가 사라진 후 같은 B가 worker02에서 Running이 되는지 반복 조회한다.
개선 후에는 대기 Job이 있는 동안에도 총량이 8로 복원돼야 한다.

```bash
kubectl delete -f examples/t03/b.yaml --timeout=90s
kubectl delete -f examples/t03/a.yaml --timeout=90s
kubectl -n pbs-next get allocations
pbsnodes -av
```

A·B의 Allocation이 Released이고 두 vnode의 할당량이 시작값으로 돌아왔는지 확인한다.
중단 시 B가 대기 중이면 B부터 정리한다. 삭제가 지연되면 Finalizer를 유지하고 PBS 상태와 Controller 로그를 확인한다.
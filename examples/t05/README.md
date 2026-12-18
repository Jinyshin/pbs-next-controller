# T05 · 같은 Worker에서 일반 PBS Job과 Kubernetes Pod의 CPU 간섭 확인

worker01에서 PBS Job과 일반 Pod에 각각 4 CPU를 요청한다.
두 작업의 CPU 허용 범위와 동시 부하 시 사용량을 비교한다.
이 예제는 CPU 간섭을 재현한다. 메모리 격리와 운영 환경의 혼합 배치 안전성은 별도 검증 대상이다.

## 1. 전용 테스트 환경 확인

아래 조건을 갖춘 환경에서만 진행한다. 예제 두 파일이 서버 설정을 변경해 주지는 않는다.

- 8 CPU인 worker01에 PBS MoM과 kubelet이 함께 동작하고 PBS cgroups Hook과 cgroup v2를 사용할 수 있어야 한다.
- 실제 PBS vnode worker01이 작업을 받을 수 있어야 한다. 같은 장비를 나타내는 논리 vnode k8s-worker01은 중복 예약을 막기 위해 격리한다.
- pbs-next-t05 Namespace에서 worker01 지정과 전용 toleration이 허용돼야 한다. 저장소 기본 정책에는 이 예외가 없다. PBS 관리 Gate가 자동 주입되지 않는지 확인한다.
- 전용 노드에 다른 작업이 없는지 확인한다. 시작 전 vnode 상태, MoM·Controller 상태와 Admission 설정을 기록한다.
- master에서 저장소 루트로 이동한다. 아래 예시는 PBS 제출 계정으로 pbsworks를 사용한다.

```bash
kubectl config current-context
kubectl get pods -n pbs-next-t05 -o wide
kubectl get pods -A --field-selector spec.nodeName=worker01
pbsnodes -av worker01 k8s-worker01
qstat
```

## 2. 같은 호스트에 두 작업 배치

master에서 PBS Job을 먼저 제출한다. 스크립트는 표준 입력으로 전달하고 CPU 요청은 qsub에 지정한다.

```bash
JOB=$(sudo -iu pbsworks /opt/pbs/bin/qsub -q workq \
  -l select=1:vnode=worker01:ncpus=4:mem=512mb < examples/t05/job.pbs)
echo "$JOB"
qstat -f "$JOB"
```

전체 Job ID를 보관한다. R 상태와 exec_host가 worker01인 것을 확인한 뒤 Pod를 생성한다.

```bash
kubectl create -f examples/t05/pod.yaml
kubectl -n pbs-next-t05 get pod jiny-t05-demo-pod -o wide
```

Pod가 worker01에서 Running이어야 한다. PBS가 실행하는 것은 일반 Job이고 Pod는 별도 작업이다.
두 작업의 기본 대기 시간은 약 30분이다.

## 3. 실제 cgroup과 부하 구간 확인

worker01에서 해당 Job과 컨테이너의 호스트 PID를 식별한다.
PBS는 Job ID와 실행 프로세스, Pod는 컨테이너 ID와 런타임 정보를 대조한다.
두 터미널에서 각 PID를 입력하고 다음 명령을 실행한다.

```bash
read -r -p '호스트 PID 입력 ' PID
CG="/sys/fs/cgroup$(awk -F: '$1=="0" {print $3}' /proc/"$PID"/cgroup)"
printf '%s\n' "$CG"
cat "$CG/cpuset.cpus.effective" "$CG/cpu.max"
```

경로가 비었거나 루트 cgroup이거나 다른 작업을 가리키면 중단한다.
실제 부하 프로세스가 해당 cgroup 아래에 포함되는지 확인한다.
각 터미널에서 다음 명령으로 약 2분간 표본을 수집한다. 출력은 작업별로 따로 보관한다.

```bash
for i in {1..240}; do
  printf '%s ' "$(cut -d' ' -f1 /proc/uptime)"
  grep '^usage_usec ' "$CG/cpu.stat" || break
  sleep 0.5
done
```

**PBS 부하**는 worker01에서 시작한다. master에서 받은 전체 ID를 입력한다.
공유 홈에서 신호 전달이 지연될 수 있어 실제 실행 노드에서 신호를 생성한다.

```bash
read -r -p 'PBS 전체 Job ID 입력 ' JOB
sudo -iu pbsworks bash -c 'touch "$HOME/t05-load-$1"' bash "$JOB"
```

**Pod 부하**는 master에서 시작한다.

```bash
kubectl -n pbs-next-t05 exec jiny-t05-demo-pod -- sh -c '
  for i in 1 2 3 4 5 6 7 8; do timeout 30 yes >/dev/null & done
  wait'
```

1. PBS와 Pod 부하를 한 번씩 따로 실행해 각각의 단독 기준값을 측정한다.
2. 두 부하가 끝난 뒤 PBS 신호를 다시 생성한다. PBS 사용량 증가를 확인하는 즉시 Pod 부하 명령을 다시 실행한다.
3. 양쪽 usage_usec가 동시에 증가한 공통 구간만 비교한다. 수집 시간이 부족하면 측정을 다시 시작한다.

## 4. 판정과 테스트 기록

평균 사용 CPU 수는 usage_usec 증가량을 경과 초와 1,000,000으로 나눠 구한다.
각 작업의 CPUSet, 단독·동시 사용량, 공통 측정 시간과 노드의 다른 부하를 함께 기록한다.

| 항목 | 기존 테스트 기록 | CPU 고정 분할 적용 후 확인할 점 |
|---|---|---|
| 허용 CPU 번호 | PBS 0-3, Pod 0-7 | 두 허용 집합의 교집합이 비어 있는가 |
| PBS 평균 사용 CPU | 단독 4.00 → 동시 2.25 | 같은 조건에서 반복 측정한 값이 사전에 정한 허용 범위 안에 있는가 |
| Pod 평균 사용 CPU | 동시 4.01 | 양쪽 모두 요청량에 근접하는가 |

기존 동시 측정 구간은 25.51초였다. CPU 번호가 겹치면 간섭 가능성이 있다.
사용량 변화도 함께 비교한다. 두 작업의 Running 상태만으로 독점성을 판정하지 않는다.

## 5. 정리

master의 제출 셸에서 이번에 생성한 Pod와 Job만 정리한다.
이미 종료된 Job은 삭제를 생략한다.

```bash
kubectl delete -f examples/t05/pod.yaml --timeout=90s
sudo -iu pbsworks /opt/pbs/bin/qdel "$JOB"
qstat -xf "$JOB"
kubectl -n pbs-next-t05 get pods
pbsnodes -av worker01 k8s-worker01
```

실제 부하 종료와 자원 반환을 확인한다.
테스트를 위해 변경한 MoM, vnode, Controller, Admission 설정은 시작 전 기록대로 복원한다.
재시연을 위해 예외를 남겼다면 범위와 제거 시점을 테스트 기록에 남긴다.

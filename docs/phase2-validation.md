# PBS NEXT Phase 2 실증 결과와 운영 점검

2026-12-30 KST · K3s 실험 클러스터 · B48 · `fix/reconcile-safety`

## 판정

정의한 PoC 범위의 검증을 마쳤다. C3 회귀 테스트와 양쪽 컨트롤러의 600초 유휴 측정이 모두 통과했다. C2에서 사용한 Job 5건은 각각 원래 세션으로 한 번 실행됐고 모두 반환됐다. C2-1A에서 삭제 전 Running 복귀를 관측하지 못한 점은 미확인으로 남긴다. 이 문서는 운영 환경 배포 승인이나 가용성 보장을 다루지 않는다.

| 기준 | 확인한 값 |
|---|---|
| 검토한 Git 커밋 | `3757703b8cb05fbfe31187fed612c4a547256aa0` |
| 양쪽 B48 실행 파일 SHA-256 | `efbb3cbde94fd3dc71c2e1d9abfbf6a0fa17e299e7c0d76b30bdae249ff18837` |
| 회귀 테스트 | Python 42개(권한 17, 호스트 신뢰 5, Hybrid Hook 20), Go 7개 패키지의 최상위 테스트 106개와 go vet 통과 |
| 집계 기준 | 총 148개. B48의 하위 사례 33개는 Go 최상위 테스트에 포함된다. Go 건너뜀 0건 |
| 종료 시 상태 | PBS 활성 서버와 컨트롤러 리더 모두 Master, Second 대기, Lease 전환 번호 48, 활성 PBS Job 0건 |
| 워커 | worker01·02는 각 8 CPU 가용, worker03은 Ready 및 cordon 상태로 PBS만 허용, 8 CPU 가용 |

검토 시 Git 작업 트리는 깨끗했고 로컬 원격 추적 브랜치와 HEAD가 일치했다. C3는 소스 테스트와 배포된 실행 파일의 해시 검증을 각각 수행했다. 재빌드 결과의 바이트 단위 일치 여부는 검증하지 않았다.

## 유휴 비용

두 호스트에서 각각 600.11초 동안 측정했다. CPU 비율은 systemd 서비스의 누적 CPU 시간 증가량을 측정 시간으로 나눈 논리 CPU 한 개 기준이다. 메모리 수치는 시작과 종료 시점의 값이다.

| 지표 | Master 리더 | Second 대기 |
|---|---:|---:|
| B34C CPU 기준값 | 0.4174% | 0.0120% |
| B48 CPU | 0.4152% | 0.0135% |
| B48과 B34C의 차이 | −0.0022%p | +0.0015%p |
| B48 누적 CPU 시간 증가량 | 2.4917초 | 0.0808초 |
| 서비스 MemoryCurrent | 16.04 → 15.68 MiB | 9.02 → 9.51 MiB |
| 주 프로세스 RSS | 43.03 → 42.59 MiB | 34.62 → 34.50 MiB |
| 서비스 저널 출력 | 8줄, 1,248 B | 0줄, 0 B |
| 자원 현황 표 출력 | 2회 | 0회 |
| Hybrid 설정 쓰기 로그 / 경고 패턴 / 재시작 | 0 / 0 / 0 | 0 / 0 / 0 |

- 같은 역할과 같은 호스트에서 B34C와 B48의 저널 출력량은 같았다. CPU 차이는 두 호스트 모두 0.003%p 미만이었다. 호스트별 1회 측정으로 성능 우열이나 장기 메모리 추세를 판단할 수 없다.
- 최적화 전 Second가 리더일 때의 10분 참고치 70,680 B, 456줄, 현황 표 114회와 비교하면 B48 Master의 출력량은 98.23% 작았다. 리더 호스트가 다르며 이 수치는 저널 텍스트 크기만 비교한다. API 호출 수나 작업 처리량의 변화율은 측정하지 않았다.
- 점검기는 구간 시작과 끝에서 상태를 조회했다. 기존 리소스 동기화 주기 5초, Lease 기간 45초, Hybrid 주기 Hook 3초를 유지했다. 현황 표 출력 횟수와 동기화 횟수는 다를 수 있다.

## 기능 및 자원 보호

| 시험 | 관측 결과 |
|---|---|
| A79·A80 사용자 경계 | pbsworks 실사용자 인증과 타 사용자 네임스페이스의 Pod 생성 거부를 확인했다. UID/GID 생략 시 1001/1001과 Strict를 주입했고 임시 NFS 경로에서 파일 소유권을 확인했다. 5노드 계정 대조 중 worker03은 현장 확인값을 사용했다. |
| B2 전용 노드 | 유휴 시 worker01의 PBS ncpus를 8 → 5 → 8로 변경하고 다른 노드는 유지했다. 실행 중인 Job이 있는 별도 시험에서는 변경 요청을 거부했고 qmgr 호출이 없었다. 상시 자동 변경의 근거로 사용하지 않는다. |
| B3 동시 제출과 Hybrid | 동시 제출 3건 중 수요가 11,000m인 8,000m 노드에서 후속 Pod를 보류했다. 부하를 걷은 후 3건 모두 같은 세션으로 Ready가 됐다. worker03 허용 시 sync → guard, 차단 시 guard → sync 순서로 반영했다. |
| B4 CPU 제한 | 같은 노드의 두 cgroup에 각 1 CPU 쿼터를 적용해 평균 0.999 및 0.998 CPU를 관측했다. CPU 허용 목록은 모두 0–7이다. 전용 물리 코어 배정은 검증 범위 밖이다. |
| B4-9 반환 대기 중 재사용 | 선행 5 CPU를 계속 계산했다. 후속 3 CPU는 8/8로 6.33초에 Ready, 후속 6 CPU는 11/8로 보류 후 31.96초에 Ready였다. 두 요청의 크기가 달라 두 시간으로 가속률을 산출하지 않는다. |
| C1 메모리 | 제한 128 MiB에서 144 MiB 읽기를 유도해 OOMKilled 137을 관측했다. 삭제 요청 전 자동 반환을 확인했다. 같은 노드의 다른 컨테이너는 8 MiB 데이터를 보존했고 oom_kill은 0이었다. |
| C1 일반 Pod와 DaemonSet | 총 요청 8/8은 승인, 9/8은 보류했다. DaemonSet 포함 시 8,250m/8,000m를 보류했고 삭제 단계 시작 6.57초 후 8,000m/8,000m에서 원래 세션으로 Ready를 확인했다. |

NFS 시험에서는 전용 임시 export를 사용했다. 기존 홈 하위 디렉터리의 직접 마운트는 거부됐다. 초기 정리 시간 초과가 있었으므로 이 결과만으로 모든 임시 경로 정리가 자동으로 끝난다고 보장하지 않는다.

## C2 컨트롤러 리더 전환

기존 리더의 정지 요청 또는 강제 종료 신호부터 새 리더의 Lease 갱신을 관측한 시간이다. 정상 정지와 강제 종료를 합친 5회 평균은 59.24초, 중앙값은 59.51초다. 기존 작업의 중단 시간으로 해석하지 않는다.

| 사례 / Job | 새 리더 | 갱신 관측 | 판정 근거 |
|---|---|---:|---|
| C2-1A / 372 | Master | 57.16초 | 검사 중단 후 원래 Allocation의 Running → Uncertain → Releasing → Released 이력을 확인했다. 삭제 전 Running 복귀는 미확인이다. |
| C2-1B / 373 | Second | 61.70초 | Running → Uncertain → Running 복귀와 동일 컨테이너를 확인했다. 결과 수신 대기 시간 초과 후 양쪽 기록을 대조했다. |
| C2-2 / 374 | Master | 56.51초 | Second의 컨트롤러가 강제 종료 5.03초 후 자동 재시작했다. 기존 컨테이너 재시작 없이 같은 세션에서 Running으로 복귀했다. |
| C2-3 / 375 | Second | 59.51초 | 리더 전환 중 DELETE를 접수했다. DELETE로부터 118.23초 후 Pod 부재와 Allocation 반환을 관측했다. |
| C2-4 / 376 | Master | 61.34초 | 공백 중 신규 Pod는 게이트를 유지했다. CREATE 기준 58.99초에 Lease 갱신, 86.93초에 Pod Ready, PBS R, Allocation Running을 함께 확인했다. |

최종 대조에서 다섯 Job 모두 보존된 일치 이력 1건, 원래 세션, run_count=1, F 상태였다. 원래 Allocation 5개는 Released였고 시험 Pod 5개는 남지 않았다. 일부 반환 과정에서 Pod 업데이트 충돌이 관측됐으며 최종 반환을 확인했다. PBS 활성 서버는 전환 시험 내내 Master에 있었다.

## 운영 중 읽기 전용 확인

Master에서 현재 리더, PBS 활성 서버, 실행 중인 작업과 워커 상태를 확인한다. 호스트 이름이나 전환 번호는 이후 정상적인 리더 교체에 따라 바뀔 수 있다.

```bash
sudo /usr/local/bin/k3s kubectl -n pbs-next get lease pbs-next-controller-leader \
  -o custom-columns='HOLDER:.spec.holderIdentity,RENEW:.spec.renewTime,TRANSITIONS:.spec.leaseTransitions'
qstat -Bf | grep -E 'server_host|server_state|scheduling ='
qstat -a
pbsnodes -aSjv
sudo /usr/local/bin/k3s kubectl get nodes worker01 worker02 worker03
```

각 컨트롤러 호스트에서 서비스와 실행 파일을 점검한다. Pod 승인·반환 로그는 해당 시점의 리더에서 확인한다.

```bash
systemctl show pbs-next-controller -p ActiveState -p MainPID -p NRestarts
sha256sum /usr/local/sbin/pbs-next-k8s-controller
sudo journalctl -b -u pbs-next-controller --since '10 minutes ago' --no-pager -o cat | tail -40
```

### 이상 징후가 있을 때

1. **게이트 대기** — 일반 Pod와 DaemonSet의 CPU 요청량, 선행 작업의 반환 대기분, 노드의 할당 가능 CPU를 함께 확인한다. PBS가 R이어도 Pod가 게이트에서 대기할 수 있다.
2. **리더 전환 중 Uncertain** — Lease 갱신 시각과 PBS 활성 서버를 확인한다. 원래 Pod UID, Allocation UID, PBS Job ID, session_id와 run_count를 대조한다. 상태가 불확실할 때 재제출하거나 finalizer를 강제로 제거하지 않는다.
3. **삭제 지연** — PBS F, 원래 Allocation의 Released, Pod 부재를 각각 확인한다. PBS F만으로 정리 완료를 선언하지 않는다. Released 객체가 남아 있어도 이력 보존일 수 있다.
4. **Hybrid 상태 불일치** — worker03의 cordon 여부, 두 Hook 설정과 workload_type을 대조한다. 컨트롤러 리더와 PBS 활성 서버를 구분한다. PBS가 원격인 호스트의 qmgr 생략 로그는 이번 구성에서 정상이다.

## 검증 한계

C3는 특정 커밋·PID·Lease와 함께 사용한 실험용 검사다. 문서 커밋이나 재시작 이후에는 해당 고정값을 먼저 검토한다. 이번 결과는 장시간 부하, 대규모 처리량, PBS 서버 자체 장애 전환, 물리 노드 장애 또는 고객 환경 운영 승인을 포함하지 않는다.

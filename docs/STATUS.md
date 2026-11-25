# 프로젝트 상태

## M0 · PASS

2026-11-25 KST. 이번 요청으로 수정 M0의 자원·시간·디스크 예산과 M1 범위에 대한 승인을 받았다. 요구사항·마일스톤 SHA-256을 기존 기록과 대조했고, 직렬 실행 때 Docker 29.4.0 / cgroup v2 / linux/amd64 / 12 vCPU / 10,429,927,424 B를 WSL 관측과 대조했다. 고정 Flink/Kafka 이미지 캐시를 확인했고 고정 Maven 이미지는 pull exit 0으로 확보했다. 첫 정상 기동 전 Windows 가용 물리 8.09 GiB, VHD backing drive C: 약 159.7 GiB 여유를 조회했다. 기존 PostgreSQL은 계속 실행했다. M0의 초기 승인 대기 기록은 아래에 보존했다.

## M1 · PASS · R1–R3

2026-11-25 KST. 종단 정합성, 저부하 및 과부하 구분, source/sink 여유, TM quota와 subtask 계측을 실측으로 확인했다. **E1 본 측정은 0회다.**

| 요구사항 | 완료 근거 |
|---|---|
| R1 | 고정 이미지 Compose, Kafka 8/8 partitions, 명시적 partition routing, seed 기반 이벤트, 비동기 open-loop 입력, keyed event-time count/sum/check, 별도 relay, terminal watermark·stop offset·전수 정답검사 |
| R2 | Flink REST, Kafka Admin/ACK, cgroup·VM/Windows, subtask 원본, 개별 latency 표본, checkpoint와 shuffle, 해시 봉인 및 CSV/JSON/SVG 재생성. [지표 사전](METRICS.md) |
| R3 | 실행 격리와 정리, 정상·과부하·계측 무효 구분, 입출력 여유, P·부하·시간·반복 및 제외 기준 고정. [시작 조건](DESIGN.md#m1에서-고정한-e1-시작-조건) · [판정 기준](M1-PROTOCOL.md) |

### 실측

입력은 정상 구간 Kafka ACK/s, 처리는 rawApplied 카운터의 경계 차분이다. checkpoint 열은 정상 구간 완료 수와 전체 실패 수다. 모든 점은 독립 1회다.

| 조건 · run ID | 실제 입력 / 처리 (events/s) | TM 사용 코어 | checkpoint 완료 / 실패 | run 상태 · 사후 결과 |
|---|---:|---:|---:|---|
| 저부하 P=8 / quota 2 [20261125t140101z-ffa381](../runs/smoke/20261125t140101z-ffa381/) | 120.00 / 119.94 | 0.263 | 2 / 0 | 재분석 VALID_STABLE · 7,800 원본, 409행 일치 |
| relay P=8 / quota 2 [20261125t140400z-71bef5](../runs/pilot/20261125t140400z-71bef5/) | 6,000.02 / 6,002.43 | 0.398 | 3 / 0 | VALID_STABLE · 750,000 원본 payload 일치 |
| broker-only [20261125t140726z-44173d](../runs/pilot/20261125t140726z-44173d/) | 6,000.08 / N/A | N/A | N/A | VALID_STABLE · 750,000 원본 ACK/LEO 일치 |
| relay P=1 / quota 2 [20261125t141007z-0a3898](../runs/pilot/20261125t141007z-0a3898/) | 5,999.78 / 5,999.96 | 0.148 | 3 / 0 | VALID_STABLE · 750,000 원본 payload 일치 |
| P=4 / quota 2 [20261125t141331z-2cf898](../runs/pilot/20261125t141331z-2cf898/) | 4,199.80 / 4,200.70 | 1.118 | 3 / 0 | VALID_STABLE · 525,000 원본, 25,789행 일치 |
| P=4 / quota 4 [20261125t141634z-a3373a](../runs/pilot/20261125t141634z-a3373a/) | 4,200.01 / 4,197.99 | 1.102 | 3 / 0 | VALID_STABLE · 525,000 원본, 25,789행 일치 |
| P=4 / quota 1 [20261125t141938z-596955](../runs/pilot/20261125t141938z-596955/) | 4,199.93 / 4,228.29 | 1.000 | 3 / 0 | VALID_UNSTABLE · 525,000 원본, 25,789행 일치 |
| P=4 / quota 1, 상한 재검증 [20261125t142741z-1cb96b](../runs/pilot/20261125t142741z-1cb96b/) | 4,699.92 / 4,488.14 | 1.000 | 3 / 0 | VALID_UNSTABLE · 587,500 원본, 25,815행 일치 |

- 4,200 조건의 세 run은 배포 JAR·소스 SHA-256, graph nodes, P, TM 메모리 3 GiB, cpuset 0–11이 일치했다. `cpu.max` quota는 100000/200000/400000 µs, period는 모두 100000 µs였다. TM 로그의 G1 및 APC=2를 확인했다.
- quota 2의 읽기 backlog는 약 14~52건이고 커밋 lag는 3,629~109,040건이었다. quota 1의 닫힌 window 잔여는 +128.92 events/s, 첫/끝 평균 차이 +8,202건이었다. 적용/입력은 1.007이었다. keyed busy의 4개 subtask별 평균은 quota 2에서 234/213/205/220 ms/s, quota 1에서 957/914/888/956 ms/s였다. quota 1 max BP는 source 999, parse 996, keyed 0 ms/s, TM throttle은 약 10회/s였다. [quota 2 시계열](../runs/pilot/20261125t141331z-2cf898/derived/series.csv) · [quota 1 subtask](../runs/pilot/20261125t141938z-596955/derived/subtasks.csv)
- 상한 재검증에서 적용/입력은 0.955, 읽기 backlog 기울기는 +238.43 events/s, ACK−applied는 +210.41 events/s였다. tail 종료 11.73초 뒤 job이 FINISHED였고 전수 정답을 확인했다. [요약](../runs/pilot/20261125t142741z-1cb96b/derived/summary.json) · [시계열 그래프](../runs/pilot/20261125t142741z-1cb96b/derived/run.svg)
- quota 2의 처리 지연 p50/p95/p99는 92/168/194 ms (n=401), window-to-visibility는 1,380/1,467/1,503 ms (n=18,432)였다. quota 1의 같은 지표는 4,237/8,588/9,573 ms와 6,250/10,954/11,547 ms였다. [quota 2 요약](../runs/pilot/20261125t141331z-2cf898/derived/summary.json) · [quota 1 요약](../runs/pilot/20261125t141938z-596955/derived/summary.json)
- E4 계측은 quota 2에서 active key-window 1,024~1,236개, 완료 snapshot full/persisted 73,492/73,492 B, parse→keyed HASH 수신 local 69.65 MB / 378,059 records, remote 0 B를 확인했다. 직접 live-state bytes와 incremental checkpoint는 N/A다. [checkpoint 상세](../runs/pilot/20261125t141331z-2cf898/raw/checkpoint-latest-detail.json) · [subtask CSV](../runs/pilot/20261125t141331z-2cf898/derived/subtasks.csv)
- 세 입출력 대조의 최저 실제 5,999.78 ÷ 1.25 = 4,799.82 events/s로 검산했다. 공통 목표 상한은 **4,700 events/s**다. 채택 조합은 **C0/C1=2/4, P=1/2/4/8, rounds=65,536**이다. 탐색 후보는 **1,050/2,100/4,200/4,700 events/s**다. 본 확증은 90/300/10초와 별도 drain, seed 41/42/43 독립 3회, 최고 3/3 안정 시험점 기준을 적용한다. [시작 조건](DESIGN.md#m1에서-고정한-e1-시작-조건)

### 구현·명령·검증

변경 파일은 `compose.yaml`, `pom.xml`, `.gitignore`, `scripts/{build.sh,run.py,environment.py,analyze.py}`, `src/main/java/bench/{Workload,Job,Driver,Reference}.java`, `src/test/java/bench/WorkloadProbe.java`, `tests/test_analysis.py`, `README.md`, `docs/{DESIGN,STATUS,METRICS,M1-PROTOCOL}.md`다. Java DataStream, Kafka client, Python 표준 라이브러리와 REST/cgroup을 사용해 수집·재현에 필요한 배포 요소를 줄였다. 각 manifest에 seed, config, 코드/JAR/image 식별자, wall/monotonic 구간, 실행 상태와 원본 해시를 기록했다.

```bash
bash scripts/build.sh
python3 -m unittest discover -s tests -v
python3 -m py_compile scripts/*.py
bash -n scripts/build.sh
git diff --check

python3 scripts/run.py --phase smoke --scenario finite-p8 --cpu 2 \
  --source-p 8 --keyed-p 8 --sink-p 8 --rate 120 --warm 15 --measure 45 --tail 5 \
  --keys 32 --hot 800000 --rounds 65536 --latency-sample 16
python3 scripts/analyze.py runs/smoke/20261125t140101z-ffa381
python3 scripts/run.py --phase pilot --scenario relay-p8 --mode relay --cpu 2 \
  --source-p 8 --keyed-p 8 --sink-p 8 --rate 6000
python3 scripts/run.py --phase pilot --scenario broker-only --mode producer --cpu 2 --rate 6000
python3 scripts/run.py --phase pilot --scenario relay-p1 --mode relay --cpu 2 \
  --source-p 1 --keyed-p 1 --sink-p 1 --rate 6000
for quota in 2 4 1; do
  python3 scripts/run.py --phase pilot --scenario "quota-$quota" --cpu "$quota" --rate 4200
done
python3 scripts/run.py --phase pilot --scenario quota-1-overload --cpu 1 --rate 4700
python3 scripts/run.py --phase pilot --scenario quota-1-overload-retry --cpu 1 --rate 4700
```

- 빌드와 Java WorkloadProbe exit 0. 최소 payload·seed 재생성, partition/분포, window 경계, checksum을 검증했다. Python 7개 테스트와 구문·차이 검사 exit 0. offset sentinel/0, 누락·reset delta, 경계·전체 추세, latency 분위수, 누락·중복·오답, SVG를 검사했다.
- Maven 최초 컴파일은 connector-base 제공 의존성이 없어 exit 1이었다. 버전을 고정해 추가했다. 최소 payload 테스트의 BufferOverflow는 41 B 헤더 계산과 입력 검증을 수정해 재통과했다.
- smoke 기동 전 실패 `20261125t134805z-3274e7`와 `20261125t135216z-0f6193`는 각각 Windows 출력 인코딩과 Flink JVM 옵션 전달 오류로 exit 1이었다. 둘 다 발행 0건이다. Windows 인코딩을 명시하고 TM 환경변수로 옵션을 전달해 재기동했다.
- 첫 종단 `20261125t135422z-635aae`는 6,000건·315행이 일치했으나 offset metric ID와 stale dump 문제로 exit 1이었다. 다음 smoke `20261125t140101z-ffa381`는 gauge가 다른 subtask에 등록된 경우를 놓쳐 최초 수집이 exit 1이었다. 원본과 manifest를 보존하고 봉인된 TM dump 시각으로 파생물을 재생성해 VALID_STABLE을 확인했다. 이후 pilot 수집기는 실제 gauge endpoint를 탐색했다.
- `20261125t142432z-0baa0c`는 ID 1,216에서 초기 발행 deadline을 넘겨 exit 1이었다. 원본을 보존하고 발행 중단, Flink cancel, 프로젝트 자원 정리를 확인했다. warm-up 첫 3초에 한해 1초 deadline을 허용하고 producer 실패를 observer에 바로 전달하도록 수정했다. 정상 구간의 150 ms와 in-flight 상한은 유지했다. 수정 전 4,200 비교는 같은 빌드로 실행했다. 수정 후 상한 검증은 별도 pilot으로 기록했다.
- 정상과 유효 과부하 pilot은 exit 0이다. 프로젝트의 Compose 컨테이너·volume·network 및 checkpoint 파일이 정리됐고 기존 PostgreSQL이 실행 중임을 조회했다. 12개 manifest에 봉인된 원본 299개 파일의 해시를 대조했다. 유효 요약 8건의 재생성은 모두 exit 0이며 판정이 일치했다. 최저 가용 WSL/Windows RAM은 5.76/3.84 GiB, 활성 Kafka 최대 디스크는 210.4 MiB였다. WSL 수집·조회 CPU의 run별 정상 평균 중 최대는 0.095코어 상당이었다.

### 남은 범위

- **NOT RUN**. E1 본 확증/반복, P=2 별도 실측, P=1·2,100 events/s 별도 pilot, 300초 정상 구간, 명시적으로 비워 둔 source split과 의도적 late/idle fixture, 강제 OOM, 장애 복구/Exactly-once, E4 C/D 실제 graph와 정답. 빈/늦은 split 및 네 variant는 E4 기능 gate에서 검증한다.
- 원본 해시를 검증하는 `scripts/analyze.py`와 위 명령으로 재현한다. `runs/`는 이 작업공간에 보존했다. 초기 기동 실패 2건과 별도로 발행 시도 10회를 기록했다. 수정 M0의 일반 7회와 예비 3회 범위를 적용했다.
- M1 gate를 통과했다. M2는 별도 요청으로 진입한다.

## M0 기록 보관

### 승인 전 상태

**M0 PARTIAL · 수정 예산과 증거 범위 승인 대기. M1 미진입.** 2026-11-25 KST. 활성 설계는 [DESIGN.md](DESIGN.md)다. 최초 M0 기록과 probe 원본은 이 문서 후반 및 [기존 evidence](../evidence/m0/20261125T122053Z/)에 보존했다. 본 실험 run 수는 0이다. 재검토 종료 시 산술·문서 내부 링크·원본 파일 대조와 `git diff --check`를 통과했다.

## M0 재검토 결과

| 항목 | 이전 미승인안 | 수정 승인안 |
|---|---|---|
| VM / 프로젝트 RAM | VM 7.73 GiB 관측 / 프로젝트 5 GiB | VM 9.71 GiB 관측 / 프로젝트 6.75 GiB |
| TM / slots / P | TM 1개·2 GiB, 4 slots, P=1/2/4 | TM 1개·3 GiB, 8 slots, P=1/2/4/8 후보 |
| TM CPU / Kafka partitions | 1·2코어, 입/출력 8/4 | pilot 1·2·4 중 2수준만 채택, 입/출력 8/8 |
| 실행 수 / 직렬 예상 / hard budget | 최대 149회 / 18시간 16분 / 24시간 | 계획 76~82회 / 9시간 54분~10시간 48분 / 예비 3회 포함 최대 85회·14시간 |
| 디스크 / 핵심 증거 | 20 GiB / 정상 300초·독립 3회 | 20 GiB / 같은 정상 구간·반복·정답·실패 보존 기준 |

### 재조사와 변경 항목 검산

조사 ID `m0-review-20261125T131303Z`, 저장소 기준 commit `af686d284cfd5925473bf074d2810c39ec48b3b2`. 자원 스냅샷은 22:13 KST부터 읽었다. 이번 변경 파일은 DESIGN.md와 STATUS.md 두 개다. 이전 로그 10개 파일(실행 입력 5개와 로그 5개)은 기준 commit과 대조했다.

| 실제 명령/원천 | 종료·관측값 |
|---|---|
| Windows PowerShell로 현재 사용자 `.wslconfig`의 자원 필드 조회, `Get-CimInstance Win32_ComputerSystem` 및 `Win32_OperatingSystem` 조회 | exit 0. 파일 존재, [wsl2] memory=10GB, processors=12, swap=2GB. Windows 보고 물리 RAM 17,121,456,128 B(15.95 GiB), 가용 6,523,920 KiB(6.22 GiB) |
| WSL `uname -srmo`, `lscpu`, `free -b`, `df -B1 -P . /mnt/c`, cgroup cpu.max/memory.max | 측정 명령 exit 0. Ryzen 5 5600X, 6코어/12스레드, affinity 0–11, 커널 6.18.58.1. MemTotal 10,429,927,424 B, MemAvailable 9,125,732,352 B. swap 2 GiB 중 0 사용. ext4 997,330,870,272 B, C 드라이브 172,420,120,576 B 여유. shell cgroup max/max. 부가 확인한 WSLInterop binfmt 경로는 없음(cat 1), Windows CIM 조회는 별도로 성공 |
| `docker info`, `docker ps`, `docker stats --no-stream` | sandbox 소켓 최초 거부(exit 1), 승인된 조회 exit 0. Docker Desktop 29.4.0, cgroup v2, 12 vCPU, MemTotal 10,429,927,424 B. postgres:15 하나, 순간 CPU 0.02%·41.81 MiB. 측정 시점 기존 서비스의 장기 여유는 미검증 |
| 고정 Flink 이미지의 `java -XX:+PrintFlagsFinal -version`, `BashJavaUtils GET_TM_RESOURCE_PARAMS` | exit 0. `--cpus 4 --memory 3g --memory-swap 3g`에서 cpu.max **400000 100000**, memory.max **3221225472**. APC=2, G1=true, ParallelGCThreads=2, ConcGCThreads=1. 계산 결과 slots=8, scheduler cpu.cores=8.0, task heap=1,610,612,736 B, Xmx=1,744,830,464 B, direct=402,653,184 B. 실제 P=8 job과 headroom은 NOT RUN |
| `docker ps -aq --filter label=org.flink-parallelism.phase=m0-revision`, `docker ps --format '{{.Image}}'` | exit 0. probe 컨테이너 0개, 기존 postgres:15 실행 중 |

Windows 설정과 실행값 모두 10GB 적용을 지지한다. 설정 편집·WSL 종료·Docker 재시작을 수행할 사유가 없다. 원본 Flink/Kafka 예제도 다시 실행하지 않았다. 상태 재현은 위 조회 명령으로 가능하다. TM 검산을 재현할 때는 아래 명령을 사용한다. 새 설정으로 Flink 프로세스를 배치하는 검증은 M1 범위다.

```bash
flink_image=flink@sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd
docker run --rm --pull=never --label org.flink-parallelism.phase=m0-revision \
  --hostname localhost --network none --read-only --tmpfs /tmp:size=16m \
  --cap-drop ALL --security-opt no-new-privileges --pids-limit 64 \
  --cpus 4 --memory 3g --memory-swap 3g --entrypoint timeout "$flink_image" 25 bash -ec '
  cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max
  java -Xmx128m -XX:ActiveProcessorCount=2 -XX:+UseG1GC -XX:ParallelGCThreads=2 -XX:ConcGCThreads=1 -XX:+PrintFlagsFinal -version
  java -Xmx128m -cp "/opt/flink/bin/bash-java-utils.jar:/opt/flink/lib/*" \
    org.apache.flink.runtime.util.bash.BashJavaUtils GET_TM_RESOURCE_PARAMS --configDir /opt/flink/conf \
    -Dtaskmanager.numberOfTaskSlots=8 -Dtaskmanager.memory.process.size=2560m \
    -Dtaskmanager.memory.network.min=256m -Dtaskmanager.memory.network.max=256m \
    -Dtaskmanager.memory.managed.size=0b -Dtaskmanager.memory.task.off-heap.size=0b \
    -Dtaskmanager.memory.jvm-overhead.min=256m -Dtaskmanager.memory.jvm-overhead.max=256m \
    -Dtaskmanager.memory.jvm-metaspace.size=256m \
    -Dtaskmanager.memory.framework.heap.size=128m -Dtaskmanager.memory.framework.off-heap.size=128m'
```

### 다음 gate의 범위

- M1은 짧은 7회로 quota 1/2/4에서 C0와 C1, P=8 가능 여부, 실측 headroom과 workload 강도를 잠근다. TM 3072 MiB, JM 1280, Kafka 1536, producer/observer 768, 수집 256으로 합계 6912 MiB다. 각 CPU 예산은 TM 1/2/4, 나머지 0.5/1.25/1/0.25로 최대 합계 7코어 상당이다. Windows와 WSL 메모리 압박·교란 시 발행을 중단한다.
- M2 8+15, M3 1+21, M4 1+15, M5 0+(6~12), M6 1+1회(짧은+장기). 예비 3회는 별도다. E3→E4 재사용 판정은 코드/JAR·물리 graph·리소스·source/sink P·부하/분포/seed·측정/계측/정답까지 대조한다. A/B 모두 새로 수행하는 경우까지 본예산에 넣었다.
- 이전 요구사항의 R3/E1 상위 경계 반복과 E2의 조건별 최대치에는 증거 범위 축소 승인이 필요하다. 대표 상단만 확증하고 다른 상단은 탐색·하한으로, E2는 같은 부하 효율과 대표 고부하 검증을 중심으로 보고한다. 양쪽 경계가 확보되지 않은 셀의 최대치와 그 비율은 N/A로 기록한다. 추가 근거가 필요하면 후보 하나당 장기 3회·예상 27분을 요청한다. 네 원문 지침에는 손대지 않았다.
- **승인 요청**은 수정 자원 배분, 76~82회 계획과 예비 3회·85회/14시간/20 GiB 상한, 위 R3/E1/E2 증거 범위 및 **다음 단계 M1만**이다. M2~M6는 각 선행 gate PASS와 별도 요청이 필요하다.

## 최초 M0 기록 (21시대 측정)

아래 환경값과 4-slot 예제는 당시 증거다. 수정안의 현재 자원값은 위 재조사 표를 사용한다.

| 요구사항 | 이번 단계에서 완료한 범위 | 후속 gate |
|---|---|---|
| R0, R1 | 네 질문 및 의존성, 자원 상한, 고정 버전/이미지·물리 graph 설계, 입력/집계/window 의미 | M1 공통 workload end-to-end |
| R2, R3 | metric mapping·누락 규칙·raw 계약, headroom·안정·제외·반복 기준안 | M1 실측 교정 및 기준 동결, M2 이후 capacity |
| E1, E2, E3, E4 | 비교군·독립/통제/종속 변수, 주요 교란·대응, 유한 정답·shuffle 경계·증거 인계 설계 | M2~M5 실험별 검증 |
| R4 | 재생성·주장↔run/도표 추적 설계 | M6 재현 및 근거 감사 |

완료 판정은 위 ID의 **M0 설계분**에 한한다. 변경 파일은 `docs/DESIGN.md`, `docs/STATUS.md`, 아래 evidence 디렉터리의 제한된 기동 명령 및 원본 로그다. 입력 문서 SHA-256은 REQUIREMENTS `4805975e065a136234b02972e708bc0edbb89f4e371e2a1cc5774abcb2b94fa9`, MILESTONES `f448e3c57356a68ef702ea7f22cf0df2a5a5e12cbd8bc075c23ff8a8f33a3e53`이다.

## 조사 명령과 관측

| 명령 | 종료/관측 |
|---|---|
| `rg --files --hidden -g '!.git'`, `git status --short --branch`, `git log -3 --oneline` | 목록·상태 0, log 128(No commits yet on master). AGENTS/README/PROMPTS 및 docs/REQUIREMENTS, MILESTONES만 존재 |
| `uname -srm`, `lscpu`, `nproc`, `free -b`, `df -PT -B1 . /tmp` | 0. WSL2 커널 6.18.58.1-microsoft-standard-WSL2, Ubuntu 26.04.1, AMD Ryzen 5 5600X, 물리 6/논리 12, affinity 0–11. RAM 총 8,299,241,472 B, available 6,668,091,392 B, swap 2 GiB 중 0 사용. 프로젝트 ext4 available 997,335,785,472 B |
| `cat /proc/self/cgroup`, `findmnt -t cgroup2`, `cat /sys/fs/cgroup/non-systemd/{cpu.max,memory.max}` | 0. shell cgroup /non-systemd, cpu.max=max 100000, memory.max=max. 이 namespace에서 cgroup mount는 ro. 하위 cpuset.cpus.effective 파일은 ENOENT, /proc/self/status와 상위 effective로 0–11 확인 |
| `docker --version`, `docker compose version`, `docker context show`, `docker info` | CLI 29.4.0, Compose v5.1.2, default. 최초 sandbox 소켓 접근 1(permission denied), 승인된 조회 0. 엔진 Docker Desktop 29.4.0, x86_64, 12 vCPU, RAM 8,299,241,472 B, cgroup v2, overlayfs |
| `docker image ls`, `docker ps`, `command -v` 도구 검사 | 최초 로컬 캐시에 Flink/Kafka/Maven 이미지 없음. 기존 PostgreSQL 실행 중. Python 3.14.4, 호스트 java/javac/mvn/gradle/flink 없음 |
| `df -h /mnt/c`, 격리 컨테이너 `df -Pk /` | 0. C: 163 GiB available, Docker overlay 998,804,224 KiB available. 실제 Docker data VHD가 있는 Windows 볼륨은 M1 직전 확인 |
| `ip -brief link`, `ss -ltn`, `curl -I …/flink-connector-kafka-3.4.0-1.20.pom` | sandbox netlink 권한 거부, Maven DNS 실패(curl 6). 승인된 host 조회에서 8081·9092 리스너 없음, 고정 POM HTTP/2 200. registry 조회·두 image pull 성공. 격리 probe는 포트를 publish하지 않음 |
| `docker buildx imagetools inspect` 및 `docker image inspect` | 0. 3개 linux/amd64 digest·Java version은 DESIGN 표에 수록. 로컬 inspect Size는 Flink 585,518,630 B / Kafka 203,632,286 B. 이 값은 전체 Docker VHD 증가량과 구별한다 |

2026-11-25에 Apache 릴리스, connector v3.4.0 고정 소스/POM, Flink 1.20 및 Kafka 3.9 버전 문서를 확인했다. Java 17 module opens, KafkaSource currentOffsets가 마지막 반환 record offset이라는 구현, window 결과의 end−1 timestamp, REST checkpointed_size/state_size와 수신 shuffle metric의 scope를 설계에 반영했다. 공식 근거 URL은 [버전·API별 설계](DESIGN.md)에 붙였다.

## 직접 검증한 범위

증거 묶음 ID `m0-20261125T122053Z`. 부하 발생 전 예산을 제한해 로컬 공개 이미지에서만 순차 실행했다. 아래 Kafka CLI probe는 broker 자체의 client를 사용한다. KafkaSource connector 연동은 M1 검증 항목이다.

| 검증 | 실행 및 결과 |
|---|---|
| quota와 슬롯 구성 | 기존 캐시의 postgres:15 셸만 `--pull=never --rm --network none --read-only --memory 64m --cpus 1/2`로 각각 기동(0). cpu.max 각각 **100000 100000 / 200000 100000**, memory.max 각각 67108864, cpuset 모두 0–11. Compose config JSON에서 quota 1/2, slots 4, 2 GiB 유지 확인(0). job P 후보는 Compose 값과 독립인 제출 인수 |
| Kafka routing 산술 fixture | Python 3, seed 41, ID 0..7999, partition=i%8, hot 여부=무부호 32비트 BLAKE2s(`41/hot/i`, digest_size=4, big endian) < floor(0.8×2³²), cold key=1+독립 key hash%1023. 각 partition에 1,000건, hot 건수 [803,817,807,776,799,800,791,814], 총 6,407(0). 이 수치는 생성 규칙 검산용 |
| window 산술 fixture | (key,t_ms,value)=(0,4999,3),(0,5000,−2),(0,9999,5),(1,19999,7). 5초 직접 집계와 salt 4개/상류 2개로 부분 집계 후 end−1 timestamp로 merge한 전체 사전 일치(0). window 0·1·3의 (count,sum)=(1,3),(2,3),(1,7). 실제 watermark·late·idle·종단 전파는 NOT RUN |
| Kafka 3건 | `kafka-01` exit 0. 3.9.1 KRaft, 입력 3줄을 acks=all로 기록, consumer에서 one/two/three 확인. 2개 partition의 end offset 0/3. 기본 CLI 라우팅을 사용한 기동 검증이며 hot routing 시험은 위 fixture에 한정 |
| Flink 1.20.5 REST 및 실제 graph | `flink-04` exit 0. Java 17.0.21.1+2, /overview의 commit 0980485, TM 1/slots 4. 단일 컨테이너 1코어·3 GiB에 JM/TM을 함께 띄운 소량 예제다. WordCount의 두 vertex 모두 P=1 → 2, HASH edge 확인. 각 job의 subtask 0에서 busy/idle/BP, numRecordsIn/Out, Shuffle.Netty.Input.numBytesInLocal/Remote 응답을 수집했다 |
| state/shuffle 확인 경계 | P=1의 counter+sink 수신 chain subtask 0은 3 records, local 106 B, remote 0 B. 완료 checkpoint의 (state_size,checkpointed_size)는 P=1 (2138,2138) B, P=2 (2968,2968) B. 각 catalog 93개 ID에서 operator live-state bytes는 확인하지 못했다. P=1 REST counts는 completed=1/failed=1, latest.failed=null이며 history에는 완료 항목만 있다. 실패 원인은 미확인이다. P=2에서는 completed=1/failed=0. 두 job 모두 의도적으로 cancel했고 capacity 판정에 사용하지 않는다 |

### 원본 로그와 수정 이력

| 실행 ID (KST 종료 시각, 분 단위) | 결과·원본 |
|---|---|
| flink-01 (21:34) | exit 1. JM/TM 스크립트 실행 뒤 REST 준비 확인 실패. [입력](../evidence/m0/20261125T122053Z/flink-probe-01.sh) · [원본](../evidence/m0/20261125T122053Z/flink-01.log) |
| kafka-01 (21:35) | exit 0. loopback broker 기동·송수신·offset 조회. [입력](../evidence/m0/20261125T122053Z/kafka-probe.sh) · [원본](../evidence/m0/20261125T122053Z/kafka-01.log) |
| flink-02 (21:37) | exit 1. loopback 바인딩 추가 후 진단 로그에서 JM이 동적 옵션을 host/webui 위치 인수로 파싱한 오류, 격리된 hostname 해석 실패 확인. [입력](../evidence/m0/20261125T122053Z/flink-probe-02.sh) · [원본](../evidence/m0/20261125T122053Z/flink-02.log) |
| flink-03 (21:40) | exit 1. `start localhost 8081`과 컨테이너 hostname을 명시해 기동 해결. P=1 JobID 9a614204f6b1c8312b5453bb18541511, checkpoint 완료 후 첫 metrics 목록에서 ID 선택 실패. [입력](../evidence/m0/20261125T122053Z/flink-probe-03.sh) · [원본](../evidence/m0/20261125T122053Z/flink-03.log) |
| flink-04 (21:42) | exit 0. 서버가 metric catalog를 게시할 때까지 재조회. P=1 JobID 53daff035e4e81a05a40e1722ad7630b, P=2 JobID 6d0ae553ba037b9fd9b7e953a4b295bc. [입력](../evidence/m0/20261125T122053Z/flink-probe.sh) · [원본 REST 응답](../evidence/m0/20261125T122053Z/flink-04.log) |

기동 시각·checkpoint ID·graph·metric 값은 가능한 범위에서 원본에 남겼다. `flink-01/02`에는 job ID가 없고, 각 기동의 정밀 시작 wall time은 별도 계측하지 않았다. 예제는 고정 문자열 한 줄, Kafka CLI는 세 줄이라 난수 seed는 N/A다. Flink 모듈 경고 `Unknown module: jdk.compiler`가 있었으며 제출과 REST 응답은 확인했다.

### 재현 명령

저장소 루트에서 위 고정 이미지가 로컬에 있을 때 아래 명령으로 최종 probe를 재현한다. 출력은 stdout이며 기존 증거를 덮어쓰지 않는다. 컨테이너에 호스트 경로를 마운트하지 않고, 모든 자식 프로세스는 해당 컨테이너 종료와 함께 회수한다.

```bash
probe_dir=evidence/m0/20261125T122053Z
flink_image=flink@sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd
kafka_image=apache/kafka@sha256:5862db4a63a6dd7d46fd14771b10a1b39e069c2c47f17d8e4640f960720a0ead
sha256sum AGENTS.md README.md PROMPTS.md docs/{REQUIREMENTS,MILESTONES}.md
docker run --pull=never --rm -i --label org.flink-parallelism.phase=m0 \
  --hostname localhost --network none --cpus 1 --memory 3g --memory-swap 3g \
  --pids-limit 256 --security-opt no-new-privileges --entrypoint timeout \
  "$flink_image" 150 bash -s < "$probe_dir/flink-probe.sh"
docker run --pull=never --rm -i --label org.flink-parallelism.phase=m0 \
  --network none --cpus 1 --memory 1g --memory-swap 1g --pids-limit 192 \
  --security-opt no-new-privileges -e 'KAFKA_HEAP_OPTS=-Xms256m -Xmx256m' \
  --entrypoint timeout "$kafka_image" 90 bash -s < "$probe_dir/kafka-probe.sh"
docker ps -aq --filter label=org.flink-parallelism.phase=m0
```

## 미검증 항목 및 승인 요청

**NOT RUN** — 본 job 빌드 및 Kafka 3.4.0 client/connector→3.9.1 broker end-to-end, TM만의 quota 변경과 targeted operator P 조합, checkpoint 실패 없는 장기 정상 구간, 실제 split offset/watermark·late·idle·terminal flush, 모든 key/window 정답·hot subtask, headroom·latency 시계·계측 비용, A/B/C/D 실제 edge와 state 가용성, E1~E4 본 실험. M0에서는 backend별 직접 live-state bytes를 입증하지 못해 checkpoint bytes를 proxy로 설계했다. M1은 기본 graph 및 필요한 계측을 검증하고 E4 전체 정합성은 M5에서 별도로 확인한다. 종료 확인에서 M0 label 컨테이너 목록은 비었고 기존 postgres:15만 실행 중이었다(exit 0). 실험용 이미지 두 개는 재사용 가능한 로컬 캐시에 보관했다.

현재 적용할 예산과 gate 승인 항목은 문서 앞의 **다음 gate의 범위**를 따른다.

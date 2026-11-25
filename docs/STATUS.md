# 프로젝트 상태 · M0

**M0 PARTIAL — 환경 조사·설계 완료, 사용자 예산/범위 승인 대기. M1 진입 보류.** 확인일 2026-11-25 KST. 최초 저장소는 지침 5개뿐이며 commit이 없었다. M0 결과 위치는 [설계](DESIGN.md)와 [환경 검증 증거](../evidence/m0/20261125T122053Z/)다. 아래 ID는 feasibility probe를 식별한다. 본 실험 run 수는 0이다.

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

| 승인할 범위 | 제안 한도 |
|---|---|
| 실험 구조 | 1 TM·4 slots, 전체 P 후보 1/2/4, TM quota 1/2, 8 input partitions. E2 5조건, E3 2 P×4분포, E4 네 구조, 핵심 조건 seed 3개 |
| 전체 실행 예산 | M1~M6 최대 149 run(짧은 49, 장기 100), 예상 18시간 16분, 여유 포함 24시간. 동시 5코어 상당·5 GiB RAM, 디스크 20 GiB, 유료 서비스 0원 |
| 다음 요청의 범위 | **M1만** 승인 시 공통 구현과 최대 8회의 짧은 smoke/pilot. M1의 run 계획 시간은 32분(회당 4분), run hard timeout 합계 40분이며 준비·구현·테스트 시간은 별도다. M2 본 측정은 별도 요청 필요. 상한 초과 또는 비교 조건의 중대한 변경 전 재승인 |

이 범위와 예산에 동의하면 “제안한 예산·범위로 M0 gate를 승인하고 M1만 진행하라”는 별도 요청으로 승인할 수 있다. 현재 M0 gate에서 남은 항목은 사용자 승인이다.

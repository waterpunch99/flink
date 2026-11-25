# Flink Parallelism 실험 설계 · M0

2026-11-25 KST. 이 문서의 rate, 임계값, 자원 배분과 run 수는 **승인용 추정치**다. 실제 기동 검증과 그 한계는 [STATUS.md](STATUS.md)에 있다. 처리 capacity 측정은 M2부터 한다.

## 실험이 이어지는 방식

| 단계 | 질문과 가설 | 한 번에 바꾸는 조건 | 다음 단계에 넘길 근거 |
|---|---|---|---|
| M2/E1 | 고정 자원에서 전체 P를 늘리면 안정 입력률이 얼마나 오르며 어디서 둔화되는가? | 균등 key, TM quota C0에서 전체 P와 입력률 | P별 안정 경계와 바로 위 부하, source/sink 여유, 병목 vertex, 기준 P0와 다음 후보 P1 |
| M3/E2 | 같은 CPU에서 병목 P를 늘리는 것과 P를 고정하고 CPU를 늘리는 것의 효율은 어떤가? | 동일 graph의 2×2 및 전체 P 증가 | 같은 actual input에서의 안정성·사용 CPU와 조건별 capacity, E3의 C·P 쌍 |
| M4/E3 | 한 key로 일이 몰릴 때 P 증가만으로 포화를 해소하는가? | 동일 C·입력에서 key 분포와 keyed P | Kafka 편차, hot key의 실제 subtask, skew와 포화 구분, E4 재사용 조건 |
| M5/E4 | 원본을 분산한 뒤 병합하거나 상류에서 미리 합치면 같은 정답을 내는 비용이 어떻게 달라지는가? | 동일 C·입력·분포에서 A/B/C/D 구조 | 원본당 CPU·shuffle, state/checkpoint, latency와 정합성. M6에서 run별 주장 감사 |

각 단계는 앞 gate PASS 후 별도 요청으로 진행한다. M1에서 CPU 강도·headroom과 판정 기준을 교정해 잠근다. 관측된 둔화나 hot 병목이 없으면 그대로 기록한다. E4는 이 경우 개선 효과에 대한 탐색으로 표시한다.

## 호스트에 맞춘 실행 단위

WSL2 Ubuntu 26.04.1, x86_64 Ryzen 5 5600X(6코어/12스레드), Docker Desktop 29.4.0/Compose v5.1.2, cgroup v2. 엔진이 보고한 12 vCPU와 7.73 GiB는 WSL에서 본 값과 같다. 양쪽 메모리를 합산할 수 없다. 조사 당시 guest MemAvailable 6.21 GiB, swap 사용 0, 기존 PostgreSQL 컨테이너 1개였다. 벤치마크를 직렬 실행하고 기존 서비스를 조작하지 않는다. 프로젝트 ext4 여유 약 929 GiB, Docker overlay 약 953 GiB, Windows C: 약 163 GiB. 가상 디스크의 논리 여유와 실제 backing drive 여유를 모두 확인한다. 호스트 JDK/Maven은 없어 Linux 컨테이너에서 빌드한다.

**버전 잠금**. 아래 SHA-256은 태그가 가리킨 linux/amd64 플랫폼 manifest다. Compose와 빌드는 `이름@sha256:…`로 고정한다. 빌드는 Maven 3.9.9, Java release 17, 런타임은 Flink 배포판 기본 module opens를 보존한다.

| 역할 | 배포판/태그 | linux/amd64 digest | 이미지 metadata의 Java |
|---|---|---|---|
| Flink JM/TM | flink:1.20.5-scala_2.12-java17 | `sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd` | 17.0.21.1+2 |
| 단일 KRaft broker/controller | apache/kafka:3.9.1 | `sha256:5862db4a63a6dd7d46fd14771b10a1b39e069c2c47f17d8e4640f960720a0ead` | 21.0.7+6 |
| 빌드 | maven:3.9.9-eclipse-temurin-17 | `sha256:82e47241881f23ad774f5db8829efca15758e8fdb5b1d64ea9f8d6420a85068e` | 17.0.15+6 |

Java DataStream `flink-streaming-java`와 `flink-clients` 1.20.5는 provided, `org.apache.flink:flink-connector-kafka:3.4.0-1.20`와 필요한 runtime 의존성은 job JAR에 한 번만 포함한다. 공식 호환표는 이 connector에 1.20.x를 지정한다. upstream POM의 kafka-clients는 3.4.0이며 producer/observer도 같은 client를 쓴다. 3.9.1 broker와 client는 지원 API 버전을 협상한다. M1에서 dependency tree, JAR hash, 실제 source/sink 왕복을 함께 검증한다. 빌드 도구·이미지·Maven 저장소는 배포물 취득에만 사용하고 실험 데이터는 로컬에 둔다. [Flink 1.20.5 릴리스](https://flink.apache.org/2026/06/08/apache-flink-1.20.5-release-announcement/) · [공식 connector 호환표](https://flink.apache.org/downloads/#apache-flink-kafka-connector-340) · [v3.4.0 POM](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/pom.xml) · [Java 17 지원 범위와 JVM 옵션](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/java_compatibility/) · [Kafka 3.9 protocol](https://kafka.apache.org/39/design/protocol/) · [Kafka 3.9 Quick Start](https://kafka.apache.org/39/getting-started/quickstart/)

### 토폴로지와 자원 예산

프로젝트 전용 Compose network에서 open-loop producer → input topic → KafkaSource → parse/normalize → 원본별 CPU 연산을 포함한 집계 → KafkaSink → output topic → 독립 observer로 연결한다. Python 수집기는 Flink REST·Kafka Admin 결과·Docker/cgroup을 읽는다. 수집을 위해 컨테이너에 Docker socket을 마운트하지 않는다. 외부 포트가 필요하면 할당된 loopback 포트만 사용한다. DataStream으로 keyBy와 local forward를 명시하면 네 구조의 shuffle 위치를 고정할 수 있다. 단일 TM은 VM 메모리 안에서 slot과 CPU를 독립 변경할 수 있으며, TM 간 통신 비용에 대한 결론은 이 설계의 범위를 벗어난다.

| 역할 | 개수 | CPU quota(코어 상당) | 컨테이너 RAM 상한 | 초기 세부 설정 |
|---|---:|---:|---:|---|
| TM | 1 | C0=1 또는 C1=2 | 2048 MiB | process 1536 MiB, network min=max 128 MiB, managed 0, HashMap state. metaspace 256, JVM overhead min=max 192, framework heap/off-heap 각 128, task off-heap 0 MiB이면 task heap 704 MiB |
| JM | 1 | 0.5 | 1280 MiB | process 1024 MiB, standalone session, 정적 slots |
| Kafka | 1 | 1 | 1024 MiB | heap 512 MiB, RF=1, min ISR=1, 비압축, log compaction 끔 |
| producer·observer·수집 | 한 묶음 | 합계 1.5 | 합계 768 MiB | JVM heap 합계 384 MiB 이내, 역할별 process CPU도 기록. host 수집기 몫을 이 예산에 포함 |

M1에서 producer와 observer는 같은 JVM의 독립 루프로 둘 수 있으며 process 공유 시 thread CPU는 보조 추정으로 표시한다. 수집기는 각 역할의 실제 범위와 중복 없는 합계를 기록한다. 프로젝트 동시 상한 **5코어 상당·5 GiB**, build는 cluster를 내리고 최대 2코어·2 GiB에서 수행한다. WSL/Windows와 기존 서비스에 여유를 남긴다. 고정 슬롯 4개, 모든 operator의 maxParallelism=128, 한 slot-sharing group, 모든 비교에서 operator chaining 비활성, streaming 모드, 고정 병렬도 스케줄링. CPU 테스트에서는 TM 컨테이너만 fresh 기동한다. JVM의 quota 자동 감지로 GC worker까지 바뀌는 것을 막기 위해 TM의 `-XX:ActiveProcessorCount=2`와 GC 종류(G1)를 고정하고 실제 JVM flags를 남긴다. CPU affinity는 현재 허용 집합 0–11을 유지해 공유 VM에서 관측한 quota 효과로 해석한다. JVM 실효 메모리와 network buffer 수는 시작 로그로 검산한다.

run마다 Compose 렌더 결과, Docker inspect의 NanoCpus/Memory, TM 내부 `cpu.max`, `cpuset.cpus.effective`, `memory.max`, REST slots/vertex P/subtask→TM/edge를 저장한다. 같은 슬롯에 서로 다른 vertex의 subtask가 들어갈 수 있다. slots 합계를 코어 수로 환산하지 않는다. quota·P·chain·slot-sharing 또는 실제 배치가 설계와 다르면 비교를 보류한다. M1은 C 1/2 × keyed P 1/4의 저부하 검산을 포함한다. P가 달라질 때 forward/rescale 등 비-keyed edge가 바뀌면 plan과 bytes를 함께 보고한다.

Checkpoint는 aligned exactly-once snapshot 모드, interval 30초, timeout 60초, 동시 1개, 완료 2개 보관, 프로젝트 ext4의 run별 filesystem 경로를 JM/TM에 같은 경로로 마운트한다. incremental snapshot과 unaligned checkpoint는 끈다. 재시작 없음, autoscaling·reactive mode 없음. KafkaSink는 AT_LEAST_ONCE와 acks=all, producer idempotence 사용. 성능 run에서 restart나 중복 결과를 허용해 정답으로 간주하지 않는다. 장애 복구 보장은 별도 실험이다.

## 이벤트와 결과의 계약

- 초기 payload 128 B 고정 이진 형식, schema version·event_id(연속 64비트)·원래 정수 key·event_time_ms·생성/전송 wall time·부호 있는 정수 value·padding. key 공간 1,024개, value 범위 ±1,000. 길이·cardinality·seed·분포·work rounds·rate를 설정으로 저장한다. event time은 run 기준 epoch(5초 경계)에 예정 송신 간격과 seed 기반 0~100 ms 지터를 적용한다. 초반 epoch 전으로 넘어가는 경우도 같은 바닥 나눗셈으로 처리한다. wall time은 지연 측정 전용이다. 비교 seed가 같으면 상대 event time·key·value·payload 길이가 같다.
- producer는 monotonic clock의 예정 시각에 비동기 송신하며 Flink 진척·lag를 기다리지 않는다. bounded inflight queue가 차거나 마감에 뒤처지면 지연·미달을 계수하고 무제한 catch-up burst를 금지한다. callback 성공 건 기준 실제 입력률, attempted/failed, Kafka client retry·buffer wait와 partition별 ack를 남긴다. 단일 producer, acks=all, idempotence, batch/linger(16 KiB/5 ms), compression=none 고정.
- Kafka input 8 partitions, output 4, auto-create/discovery 끔. 명시적으로 `partition=event_id % 8`을 선택한다. payload key와 salt는 서로 다른 seed domain의 hash로 뽑는다. uniform은 전체 key에서 균등, hot은 확률 h로 key 0, 나머지는 1..1023에서 균등. source P≤4이며 실제 split 배정을 저장한다. producer·broker histogram, source split별 rate, Flink의 정수 key hash→key-group→subtask 예상표와 같은 key를 처리한 실제 subtask index·건수를 대조한다. tuple salt도 실제 직렬화 타입/hash로 검산한다. [Flink 1.20.5 KeyGroupRangeAssignment](https://github.com/apache/flink/blob/release-1.20.5/flink-runtime/src/main/java/org/apache/flink/runtime/state/KeyGroupRangeAssignment.java)
- 원본마다 같은 정수 혼합 루프를 한 번 수행한다. rounds 초기 후보 32/128/512를 M1에서 낮은 부하로 교정한다. 결과의 하위 16비트도 window checksum으로 합산해 observer에서 확인한다. 모든 구조에서 최종 `(key,start,end,count,sum(value),sum(check))`는 동일해야 한다. 거부된 late 레코드는 별도 계수한다. per-event CPU는 A/B의 keyed 집계, C의 salted partial, D의 local partial에서 실시한다. merge는 이미 계산한 정수 델타만 더한다. 이 선택으로 E3에서 한 key에 집중되는 CPU 비용과 E4에서 그 비용을 옮긴 효과를 관찰할 수 있다. 이 합성 CPU 작업의 운영 대표성은 미검증이다.
- window는 UTC epoch 기준 5초 tumbling `[start,end)`, end−1 ms에서 최종 1행, early firing 없음, allowed lateness 0. source split별 1초 bounded out-of-orderness, watermark 발행 주기 200 ms. 기본에서는 자동 idleness 제외를 끄고 빈 split이 watermark를 막는 구간도 기록한다. 열린 window에 대한 순서가 바뀐 이벤트는 수용한다. 이미 닫힌 window 입력은 side output/카운터로 확인한다. 성능 입력은 허용 지터 안에서만 만들고 late drop 0건을 요구한다. 의도적 late fixture는 모든 경로에서 watermark가 해당 경계를 지난 것을 확인하고 주입한다. idle 후 재개와 영구 빈 split을 별도 fixture로 검증한다.
- topic/group/output/checkpoint는 run마다 새로 만든다. producer가 보낼 event 수와 라우팅이 정해지므로 **빈 input topic**의 partition별 시작 0 및 exclusive stop offset을 제출 전에 계산할 수 있다. STREAMING 모드의 `KafkaSourceBuilder.setBounded(OffsetsInitializer.offsets(stopMap))`를 사용한다. 실제 end offset이 아직 0인 상태에서 미래 stop까지 읽는 동작, empty split, 시작 전 READY와 종단 watermark를 M1에서 시험한다. 목표 부하 종료 후 ack를 회수하고 stopMap=broker end와 reader 도달을 확인한다. terminal watermark로 마지막 window까지 닫고 bounded job FINISHED, sink flush와 observer의 output end 도달 후 정답을 비교한다. 측정 중 Kafka를 미리 채우지 않는다. 전송 실패로 stop에 미달하거나 제한 시간 내 종료하지 못하면 원인을 남기고 cancel한다. [Connector 3.4.0 bounded source API](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/KafkaSourceBuilder.java) · [Flink 1.20 windows](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/)

### E4에서 유지할 정답과 바꿀 경계

| 군 | 첫 원본 처리 → 최종 처리 | 검증할 물리적 차이 |
|---|---|---|
| A | 원래 keyBy → keyed P0 window | raw key shuffle 한 번 |
| B | 같은 구조, keyed P1 | A와 같은 salt 없는 key 배정, 나머지 P 고정 |
| C | keyBy(key, hash(event_id, salt seed) % S) → P1 partial → keyBy(original key) → P0 merge | 원본 shuffle와 partial shuffle 두 번. S=4 출발, 실제 salt→subtask 충돌과 partial 수 기록 |
| D | parse와 같은 Pu의 forward local partial → keyBy(original key) → P0 merge | 첫 raw key shuffle 없음. Pu개 map에서 (key,window)별 부분 결과를 만든 뒤 partial만 key shuffle. forward edge의 local 전송 비용도 따로 보고 |

C와 D는 각 bucket/window가 닫힐 때 `(key,start,end,delta_count,delta_sum,delta_check)`를 한 번 내고 삭제한다. payload에 원래 경계를 싣고 record timestamp는 end−1로 유지한다. watermark보다 먼저 해당 partial 전부를 보내고 같은 크기의 downstream event-time window가 같은 원래 key로 병합한다. D는 subtask-local map과 watermark 처리 및 checkpoint용 managed operator state가 필요하다. checkpoint 때 flush하면 추가 partial과 지연이 생기므로 상태만 snapshot한다. 모든 군의 late 규칙·경계·원본 작업·최종 공개 주기는 동일하게 검증한다. [연속 window와 결과 timestamp](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#consecutive-windowed-operations)

독립 참조기는 Flink의 keyBy·watermark·집계 코드를 재사용하지 않고 seed/입력 명세로 정수 연산과 window 바닥 나눗셈을 수행한다. 입력 ACK·partition offsets, 총 원본 수, 예상/실제 (key,window) 집합의 missing/extra, 각 count/sum/check, 최종행 중복과 late 거부 수까지 비교한다. 작은 finite fixture에는 양 경계 ±1 ms, sparse/빈 window, 음수, uniform/hot, 같은 시각, 허용 순서 역전, 닫힌 window, idle partition·마지막 미완 window를 포함한다. M5는 네 군의 정확성 통과 후에만 부하를 준다. 본 run도 post-drain 전체 대조를 통과해야 하며, 틀린 군은 성능 결론에서 제외하고 raw를 보존한다.

## 계측 경계와 판정

M1은 실행 중 REST에서 metric ID를 먼저 열거하고 소량의 알려진 입력으로 이름·단위·scope·단조성을 검산해 `docs/METRICS.md`를 고정한다. 아래 이름은 1.20 계열의 수집 후보이며 M0에서 직접 읽은 값은 STATUS의 예제 범위로만 해석한다. REST metric fetcher 기본 갱신 간격은 10초다. M1에서는 서버의 `metrics.fetcher.update-interval=2 s`와 수집 주기 5초로 시작해 계측 비용을 검증하고 모든 비교에 같은 설정을 적용한다. 첫/마지막 경계 sample을 별도 채취한다. [1.20 metric fetcher 설정](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/#metrics-fetcher-update-interval) 작업별 counter 두 점의 차이를 실제 monotonic 경과 시간으로 나누며 gauge 갱신 주기보다 촘촘한 관측은 독립 표본으로 세지 않는다. [1.20 Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/) · [1.20 Monitoring REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/)

| 지표·단위 | 원천과 계산 | 실패 시 처리·해석 경계 |
|---|---|---|
| 입력·처리·출력 (events/s, rows/s) | ack 원본/s, source emitted 원본/s, 최초 raw 집계 완료 직후 사용자 counter `rawApplied`/s를 따로 수집. 각 vertex numRecordsIn/Out. 최종 공개된 유일 key/window의 count 합과 final rows/s, partial rows/s 별도 | C/D merge에서 rawApplied 재증가 금지. sink 누적 갱신을 합산하지 않는다. input/read/apply/visibility의 차이를 남긴다 |
| backlog (records) | 8개 partition별 Admin latest(다음 offset) − (KafkaSourceReader.currentOffsets + 1). v3.4.0은 record.offset()을 기록한다. 첫 read 전에는 확인된 시작 offset 사용, 미등록과 sentinel 구별. LEO와 reader 채취 시각 차이도 기록 | 마지막 읽은 offset이 0인 1건 시험, drain 후 0 검산. committed group offset은 이미 next여서 LEO−committed를 별도 표기. pendingRecords는 fetch 단계 proxy로 검산 후만 사용 |
| 내부 대기 (events) | 누적 ACK−누적 rawApplied 및 누적 ACK−최종 공개 count. 마지막 것은 열린 window와 sink 대기 포함. 동일 watermark 단계·닫힌 window별 잔여와 장기 추세 대조 | 비동기 채취 오차로 생긴 음수도 원본에 남긴다. read lag만 작고 내부 대기가 증가하면 안정으로 인정하지 않는다 |
| busy/idle/BP (ms/s) | `/jobs/{jid}/vertices/{vid}/subtasks/{i}/metrics`에서 busyTimeMsPerSecond, idleTimeMsPerSecond, backPressuredTimeMsPerSecond. 같은 subtask의 입력률·downstream BP·CPU·GC를 대응 | subtask별 시계열·분포·max/mean·CV(평균 0은 N/A). chain 이름과 operator UID를 저장. 높은 BP 단독으로 병목을 확정하지 않는다 |
| CPU·메모리 | TM별 cpu.max, Δcpu.stat.usage_usec/1e6/Δ초, Δnr_throttled 및 Δthrottled_usec, memory.current/events와 JVM heap/GC. JM·broker·producer·observer CPU 및 VM /proc/stat, MemAvailable, swap도 동시간 수집 | 할당당 capacity=C(P)/quota, 사용당 효율=정상 구간 rawApplied 증가량/실소비 TM CPU-seconds. 보조로 전체 프로젝트 CPU 비용. VM 밖 Windows 경합은 관측 한계로 기록 |
| latency (ms) | seed와 event_id 독립 hash로 약 1/256 표본. 입력 직전 send wall time→A/B/C/D의 첫 원본 집계 완료 시각. 별도로 원래 window의 예정 wall-clock end→observer가 최종행 poll한 시각. sink poll/linger·clock skew 포함 | 같은 VM 기준 시계, 시작/종료 wall/monotonic 쌍과 observer 왕복으로 offset·오차 확인. 음수/시계 점프는 조사. subtask 원본 표본 병합 후 p50/p95/p99·n, backlog 중 아직 미처리된 표본 수와 drain 분리. 사용자 SLO 없음 |
| state·checkpoint (entries, B) | HashMap backend는 keyed state가 JVM heap에 있다. 현재 열린 (bucket,key,window) 수·partial 수를 사용자 gauge로 세고 GC/heap은 TM 전체로 기록. 완료 checkpoint ID별 REST state_size(full), checkpointed_size(해당 snapshot에 기록한 크기), duration/type, vertex별 값과 시점의 active windows를 보존 | operator별 live RAM bytes는 검증된 직접 metric이 없으면 N/A. full snapshot 설정이므로 incremental backend 실험값 N/A. checkpoint bytes는 직렬화된 상태의 proxy이며 heap/working-set과 다르다. RocksDB native estimate는 이 backend에 적용되지 않는다 |
| shuffle (B/s, records/s, B/event) | 단일 입력의 수신 vertex/subtask에서 Shuffle.Netty.Input.numBytesInLocal + numBytesInRemote 및 numRecordsIn의 구간 차분. raw→집계, partial→merge, forward와 sink 입력을 edge별로 표기. 공통 parse 출력부터 최종 집계 입력까지의 합계와 각 edge 유형을 보고 | 여러 입력이 섞이면 task 총량만 표기, edge attribution N/A. local/remote 분리, sender 재합산 금지. 1 TM에서는 remote 미관측이 예상된다. 체인 내부는 N/A. bytes가 없으면 실제 rows와 serializer 표본 길이 곱을 payload 추정치로 표시하고 checkpoint/disk/NIC I/O를 대신 넣지 않는다 |
| 신뢰성 | job/attempt/restart, completed/failed checkpoint, GC, OOM, Kafka 오류, seed별 정답, collector 비용·지연·누락·재시도 | reset을 포함한 delta 폐기, 원본 시각·사유 유지. 필수 구간 coverage 95% 미만 또는 연속 15초 초과 결측, 경계 counter 누락은 INVALID. 부하로 실패한 증거는 별도 보존 |

Offset 보정은 connector 버전에 의존한다. checkpoint의 업로드 크기와 full size도 원본 REST 필드로 대조한다. [3.4.0 split reader 구현](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/reader/KafkaPartitionSplitReader.java) · [1.20 checkpoint monitoring](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/checkpoint_monitoring/) · [1.20 state backends](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/state_backends/)

### 실행 구간과 안정성 초안

1. Fresh graph/state/offset, slots·quota·clock·disk 확인 후 READY에서 입력을 시작한다. smoke는 기능만, M1 pilot과 본 단계 범위 탐색은 각 4분 예산(예: warm-up 30초, 관측 90초, 나머지 기동/drain)으로 구분한다. 본 확증은 warm-up 90초 + 정상 300초 + 10초 같은 rate의 tail + 최대 90초 drain, 기타 기동/정리 포함 계획 9분, hard timeout 10분이다. 정상 종료 경계의 stop/flush와 terminal watermark는 정상 구간 밖에 둔다.
2. M1에서 먼저 broker/producer 단독과 source→parse→경량 pass-through→같은 Kafka sink/observer의 headroom을 검증한다. 후보 중 직렬 입출력 대조인 source/sink P=1을 포함한다. 집계 부하 상한 8,000 events/s의 1.25배인 최대 10,000에서 actual·offset·CPU·sink 처리 확인. 이 여유가 안 나오면 검증된 headroom/1.25 이하로 부하를 낮춘다. pass-through는 출력이 원본 수만큼 발생하므로 sink의 보수적 대조다. 포화 원인이 불분명하면 동일 source/sink P의 대조를 사용한다.
3. 정상 구간 전체 actual/target 0.95~1.05, rawApplied rate/actual ≥0.99, 오류·restart 0, 정상 구간 완료 checkpoint ≥6·실패 0, post-drain 정확성 모두 충족해야 안정 후보다. read lag·ACK−rawApplied에 대해 5초 표본의 OLS 기울기 ≤ max(1 event/s, actual×0.005), 마지막 60초 평균−처음 60초 평균 ≤ max(8 events, actual×1초)를 **모두** 요구한다. 닫힌 window별 ACK−최종 공개 count의 잔여 추세도 같은 단위/구간으로 검사한다(상대 window 경계·동일 관측 지연으로 정렬). 지연된 window가 계속 늘면 실패다. 열린 window를 제외한 잔여는 source watermark만으로 자르지 않고 producer 예정 시각이 끝난 window와 sink의 공개 진척도 함께 비교해 watermark 정체를 검출한다. 짧은 탐색은 90초 관측 중 완료 checkpoint ≥2를 기능 기준으로 사용하고 그 결과는 경계 후보 선정에만 쓴다. 300초·완료 ≥6·3반복의 capacity 판정은 장기 확증에 적용한다. 초기/후기와 전체 기울기를 모두 남긴다. 임계값은 M1 안정/과부하 pilot으로 측정 잡음을 점검한 뒤 M2 전에 동결한다.
4. 정상 입력을 냈지만 처리·backlog·checkpoint가 과부하로 무너지면 VALID_UNSTABLE, 모두 충족하면 VALID_STABLE. producer 미달·설정/계측 오류·외부 경합은 INVALID, 정답 오류는 INVALID_CORRECTNESS로 원인 조사, 안전 중단은 ABORTED와 마지막 관측·원인을 남긴다. producer가 시스템 한계인 지점도 보고한다. SLO 없는 latency는 분포로만 비교한다. 안정과 불안정이 섞이면 경계 불확실로 남긴다.
5. seed 41/42/43을 조건 간 매칭하고 각 seed block 내 확증 순서를 사전에 난수 순열로 저장한다. 탐색은 낮은 rate부터 fresh run으로 증가 후 경계 이분. capacity는 **3/3 안정인 가장 높은 시험 조건의 실측 입력률**(중앙값·범위와 개별 actual), 바로 위 불안정 입력률 및 유효 n과 함께 표시한다. 안정점만 있으면 하한 ≥, 첫 점부터 불안정이면 상한만 남긴다. 같은 부하 비교는 같은 목표 외에 paired actual 차이 ≤2%를 요구하고 효율은 안정·동일 처리량끼리만 비교한다. 기준 변경·코드 변경으로 비교가 깨지면 영향군 전체 재검증 또는 결론 보류다.

## 후보 매트릭스와 직렬 실행 예산

모든 수치는 상한 내 배치 계획이다. 초기 rate 후보는 250, 500, 1k, 2k, 4k, 8k events/s이며 M1 범위 결과로 시작점을 고른다. 한 P당 최대 4개 탐색점을 배증/이분에 쓴다. E1 C0=1, 전체(source/parse/keyed/sink) P=1,2,4. P0/P1은 인접한 검증 P 중 E1 병목이 관측된 기준/확장 쌍으로 선택하고 선택 이유를 실행 전에 기록한다.

| 단계 | 탐색·smoke/pilot 예산 | 독립 장기 run 예산 | 산출 기준 |
|---|---:|---:|---|
| M1 | 8 | 0 | 저율 CPU/P 네 조합, 고정/과부하, headroom·수집·정리. 작은 유한 fixture는 기능 검사 |
| M2/E1 | 3 P × 4 = 12 | 3 P × 2 경계 × 3 = 18 | P×rate 표, 안정/경계/과부하 시계열. speedup=Cp/Cbase, 증분=Cp/Cprev−1, 병렬 효율=speedup/(P/Pbase) |
| M3/E2 | 5조건 × 4 = 20 | 5 × (2 경계 + 1 공통 부하) × 3 = 45 | (C0,P0), (C0,P1), (C1,P0), (C1,P1)은 병목만 변경, 나머지 P=P0. 다섯째는 C0·전체 P1. E1 증거와 코드/graph가 같아도 이 예산은 재실행 허용. 공통 부하는 가장 낮은 안정 경계의 약 80%에서 선택 |
| M4/E3 | 최대 4 | 2 P × (uniform, 25%, 50%, 80%) × 3 = 24 | E2의 고정 C, source/parse Pu=P1, sink도 고정, keyed P0/P1. 공통 rate는 uniform P0 안정 경계 인근에서 선택. subtask별 input/busy/BP·CV/heatmap, latency/lag. 공통 부하와 병목 재현 조건을 E4로 전달 |
| M5/E4 | 최대 4 | A/B/C/D × 3 = 12 | E3 동일 C/분포/rate/seed/Pu/sink. 네 군의 정답, 성능과 원본당 비용. 필요 시 한정된 탐색 4점, 미확증 capacity는 탐색 표시 |
| M6 | clean smoke 1 | 대표 재검증 1 | 같은 raw에서 표·그래프 재생성, 대표점 정합성 |
| **합계** | **49** | **100** | **최대 149 run**, 본 실험 핵심 셀 n=3. 단계 중단 시 미실행 표기 |

E2는 CPU 증가당 capacity 개선율 (Ccap1/Ccap0−1)/(quota1/quota0−1), 목표를 만족한 최소 *시험* quota와 P, targeted P 대 전체 P의 upstream/downstream 변화를 보고한다. E3는 단순 hot 집중과 capacity 제한(같은 actual에서 uniform 안정→hot 불안정)을 구분한다. E4의 local forward, partial map, 추가 operator·버퍼와 원래 key merge CPU도 비용이다. 세 단계 공통 부하의 분모는 성공한 원본 events/s다.

- 짧은 run 49×4분 + 긴 run 100×9분 = **18시간 16분** 계획. hard timeout 짧은 5분/긴 10분을 모두 쓰면 20시간 45분. 전체 실험 실행 예산 **24시간**에 이미지/구동·기능검사·검증·재생성 여유 포함(코드 작성 및 승인 대기 제외). 장비 하나에서 직렬로 여러 세션에 나눠 수행한다. 실패·재실행도 배정된 run/시간에서 차감하며 셀을 채울 수 없으면 PARTIAL/재승인이다. 외부 인프라 비용 0원, 전력·개발 시간은 별도다.
- 최고 본부하의 400초 입력 × 8,000 × 128 B = 409.6 MB(0.38 GiB)/run. Kafka record·index·segment 여유 2배로 입력 0.77 GiB, 정상 output 상한 대략 1,024 key × 81 windows × 64 B ≈ 5.1 MiB(레코드 overhead 별도). pass-through에서는 output이 원본 수까지 늘어 양쪽 topic을 예산에 넣는다. 누적 입력 payload는 100개 장기 run이 모두 상한이면 약 38 GiB를 **순차 기록**한다. 실제 파일 증가량은 pilot에서 계측한다.
- 디스크 동시 상한 **20 GiB**. 공식 이미지·Maven/build cache 5, 활성 Kafka 입·출력/segment 3, checkpoint·임시 파일 2, 전체 불변 raw/derived 8, 여유 2 GiB. raw는 완전한 최종 결과·참조 비교·histogram·시계열·표본·설정·로그를 압축 보존하고, 입력은 seed/ID 범위·schema·hash·ack 예외로 재생한다. 장기 run당 보존 50 MiB 전후를 가정해 100개 약 4.9 GiB. headroom 대조의 원본 크기 출력은 스트리밍 검증·checksum·오류 표본을 보관한다. project 전용 topic만 run 종료 검증 후 회수한다. 측정 도중 retention으로 입력을 잘라내지 않는다.
- 시작 전 VM 가용 메모리 ≥6 GiB, Docker/작업 FS와 실제 backing drive 여유 ≥30 GiB를 확인한다. 실행 중 5초마다 메모리·swap·디스크/프로젝트 사용량과 경과를 관측한다. MemAvailable <1 GiB가 15초, 지속 swap-out 15초, OOM, 실제 여유 <15 GiB, 프로젝트 18 GiB(정리 여유 2 GiB 확보), 해당 run timeout, 전체 상한 도달 시 신규 발행을 중지한다. 호스트의 다른 부하가 지속되면 대기해 재시도한다. backing 위치 미확인이면 M1 시작 전 Docker Desktop 저장 위치를 확인한다.
- 정상 종료는 발행 종료 → ack/stop offset 확인 → 최대 90초 drain/terminal watermark → output 가시성/정답 → manifest 봉인 → 해당 run의 임시 topic·checkpoint만 회수한다. 비상 시 발행 중지, job ID로 cancel, 가능한 마지막 원본·offset·stderr·리소스/사유 기록, 해당 Compose project 이름과 label을 확인해 서비스 종료. 메모리/OOM·디스크 긴급이면 즉시 종료를 우선한다. 다른 컨테이너·볼륨과 공용 캐시, 기존 raw는 정리 대상 밖이다. 안전 정리·부하 조정·중단 판정은 M1에서 작은 입력으로 시험한다.

## 재현과 승인

`runs/<phase>/<run_id>/`를 배타적으로 생성한다. UTC 시작 시각+난수 suffix, experiment/scenario, seed, schema, 코드 commit 및 dirty-tree/생성 JAR/config SHA-256, image digests와 java -version, 실효 설정, 시작/종료 offsets, 환경 및 자원 표본, job ID/graph·placement, 구간별 wall/monotonic 시간, 정답/오류·제외 사유·종료 상태를 manifest에 연결한다. raw는 append-only로 봉인하고 derived에는 분석 버전·입력 해시·명령을 남긴다. fixture와 smoke/pilot/탐색/확증은 경로·차트 라벨을 구분한다. 변경 전 결과를 덮어쓰지 않는다. M6 주장은 run ID→원본→요약 CSV→단위·n·환경이 붙은 차트 경로로 역추적하며 관측·가설·미검증을 구별한다.

M0 승인 대상은 위 고정 스택, 비교 조건, 자원·디스크·시간·run 상한이다. M1에서 범위 안의 pilot으로 후보를 좁히되 질문·핵심 3반복·네 variant·공통 의미를 바꾸거나 상한 확장이 필요하면 원안과 변경안을 제시한다. 승인과 별도 단계 요청이 있어야 다음 gate로 진행한다. 외부 문서와 고정 소스의 확인일은 모두 2026-11-25이다.

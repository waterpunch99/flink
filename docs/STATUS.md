# 프로젝트 상태

## M6 · PASS · R4

2026-11-27 KST. 원본 보존, 분석 오류 수정, 독립 환경 재생성 및 블로그용 근거 묶음을 완료했다. 본 실험 결론에는 M2~M5 확증만 사용했다. [통합 근거 패키지](M6-EVIDENCE.md) · [감사 결과 JSON](../runs/m6/reproduction/audit.json) · [run별 상태·config·해시·누락](../runs/m6/reproduction/run-audit.csv) · [요약·SVG 해시 대조](../runs/m6/reproduction/derived-hashes.csv)

### 이전 단계 감사와 증거 범위

| 단계 | 감사 상태 | 검증 결과와 남은 범위 |
|---|---|---|
| M0 · R0~R4 설계 | PASS | 요구사항·마일스톤 해시, 고정 이미지·자원 값, probe 5건의 로그·입력, 85회/14시간/20 GiB 배정을 확인했다. 실패 probe 3건은 그대로 보존했다. |
| M1 · R1~R3 | PASS | 시도 12개, 원본 299개. manifest 기준 안정 5·유효 불안정 2·무효 3·중단 2건. 이전에 분석을 교정한 smoke `20261125t140101z-ffa381`는 새 분석에서도 안정·7,800건 정합성 일치다. 당시 INVALID manifest와 원본은 보존했다. |
| M2 · E1 | PASS | 탐색 8회·확증 15회 모두 유효 안정, 발행 전 중단 1회. 같은 4,200 목표의 P=1/2/4/8은 각각 3/3 안정이었다. P=1의 4,700은 3/3 안정이며 전 P의 최대치·포화 상단·speedup은 N/A다. |
| M3 · E2 | PASS | 짧은 점검 1회·장기 21회 모두 유효 안정, 발행 전 중단 2회. E1의 두 참조 셀 6회는 해시·환경·graph·계측을 대조해 재사용하고 신규 반복에서 제외했다. 공통 부하 비용은 비교했고 셀별 최대치·quota 증설에 따른 capacity 이득은 N/A다. |
| M4 · E3 | PASS | 탐색 1회·장기 15회 유효, 발행 전 중단 1회. 장기는 안정 14·유효 불안정 1건이다. 실제 Kafka 분할과 key 0 소유권을 대조했다. 80% 두 P 모두 3/3 안정이고 상한 내 반복 포화는 미관측이다. 50%·P=4의 장기 반복은 NOT RUN이다. |
| M5 · E4 | PASS | 부하 전 네 fixture를 원본 입력·ACK·종료 계수·독립 정답으로 재검증했다. 신규 12회·18개 seed 쌍 모두 유효, 장기 안정 10·유효 불안정 2건이었다. 최대 capacity·multi-TM·salt sweep은 NOT RUN이다. |

M0~M5의 93개 manifest와 raw 2,759개를 확인했다. 단계 배정·일지·seed·실제 발행 순서, 명령과 종료 코드, 구간과 offset, 컨테이너 quota·이미지, 물리 graph·배치·checkpoint·정답을 교차 검증했다. 확인 가능한 소스 파일 해시는 저장소 이력과, 실행 해시는 봉인 계획과 대조했다. M1 초기의 저장되지 않은 수정본과 일부 E1~E4 중간 분석·감사 소스는 Git 객체로 확인할 수 없어 색인에 경로를 남겼다. E4 첫 C 실행의 사후 감사 해시 개정은 기존 계획과 개정 기록 양쪽을 사용해 검증했다. E3 1회 및 E4 2회의 발행 전 checkpoint 실패는 유효 불안정으로 유지했다. [M0 probe](../evidence/m0/20261125T122053Z/) · [E4 감사 개정](../runs/e4/host-audit.json)

### 수정과 재현 검증

- `scripts/{analyze,e1,e2_report,e3_report,e4,e4_report}.py`에서 카운터 중간 reset을 N/A로 처리하고 CPU 정상 경계를 각 cgroup의 실제 조횟값 시각에 맞췄다. backlog 추세와 E1/E2 subtask 평균은 신선한 정상 표본을 사용한다. 집계 정답 검사에 잘못된 창 끝·출력 파티션·참조 중복 검증을 추가했다. E4가 기존 요약 없이 raw로 재생성되도록 순서를 수정했고, 안정 비율은 SVG에 안정/유효로 표시했다. [지표 범위](METRICS.md)
- `scripts/m6_audit.py`는 새 결과 경로에 원본과 봉인된 일지를 연결하고 보고서·차트를 생성한다. `tests/test_analysis.py`에 reset 및 정답 회귀를 보강했다. README, 근거 패키지, 이 상태 문서와 지표 사전을 갱신했다.
- 독립 분석 체크아웃에서 기존 파생물 없이 `python3 -S scripts/m6_audit.py`를 실행했다. exit 0, M6 포함 manifest 96개·raw 2,838개·파생물 459개·SVG 128개를 검증했다. 기존 확증 판정과 3/3 안정 하한은 일치했다. 기존 캠페인 파생물 가운데 14개 파일의 해시가 바뀌었다. E1 TM 평균 실사용 차이는 run당 최대 0.00136코어, E3 read backlog 기울기 집계 차이는 최대 0.006 events/s 이내였고 관측 해석은 유지됐다. 각 보고서의 로컬 링크와 SVG 구조도 검사했다. [재생성 로그](../runs/m6/regeneration.log)
- `python3 -m unittest discover -s tests -v` 23개 PASS. `python3 -m py_compile scripts/*.py`, `bash -n scripts/build.sh`, `git diff --check` exit 0. 원본 전용 입력 재생성 결과와 명령은 위 출력 경로 및 근거 패키지에 있다.

### 깨끗한 런타임과 승인 예산

고정 Maven 이미지와 기존 로컬 의존성 캐시를 사용해 새 ext4 Git 체크아웃 `511848f229298c098c1e48739502ec4501168a14`에서 빌드했다. `bash scripts/build.sh` exit 0 및 WorkloadProbe PASS. E4 기준 JAR와 재빌드 JAR의 전체 SHA-256은 다르며 6,922개 ZIP 엔트리의 내용과 순서는 일치했다. 메타데이터 차이는 ZIP 엔트리 23개의 타임스탬프였다. [빌드 로그](../runs/m6/build.log) · [JAR 대조](../runs/m6/jar-comparison.json)

최초 `/tmp` 체크아웃은 tmpfs 여유 4.72 GiB로 승인 시작 한도 30 GiB에 못 미쳐 발행 전 ABORTED(exit 1)였다. 프로젝트 ext4의 새 체크아웃에서 시작 검사를 통과했다. D 구조 smoke `20261127t061448z-7213c8`은 exit 0, VALID_STABLE이다. 실제 입력 120.00 events/s, 적용 120.01 events/s, 7,800건·409행 전수 일치, 정상 checkpoint 1회·실패 0회였다. [중단 원본](../runs/m6/preflight-attempt/smoke/20261127t060112z-1e862e/manifest.json) · [smoke 원본](../runs/m6/runtime-checkout/runs/smoke/20261127t061448z-7213c8/manifest.json) · [실행 일지](../runs/m6/execution.log)

대표는 처리 집중과 HASH/전체 local 비용을 함께 보여 준 E4 D·seed 41을 선택했다. `20261127t061804z-9de2b6`은 exit 0, VALID_STABLE이다. 300초 정상 구간 실제 입력/적용은 4,700.02/4,700.20 events/s, 적용/가시성 p99는 173/1,488 ms, 정상 checkpoint 10회·실패 0회였다. 원래 `20261127t042933z-eb916e`와 1,880,000건, epoch 정규화 후 최종 81,174행 전체가 일치했다. M6 run은 원래 셀의 반복수에서 제외했다. [대표 manifest](../runs/m6/runtime-checkout/runs/confirmation/20261127t061804z-9de2b6/manifest.json) · [원래 E4 run](../runs/confirmation/20261127t042933z-eb916e/manifest.json) · [대조 결과](../runs/m6/reproduction/representative.json)

M6 발행 2회, runner 합계 585.67초였다. 대표 실행의 최저 WSL/Windows 가용 RAM은 5.63/3.52 GiB, Kafka 최대 287.42 MiB였다. 누적 발행은 85/85회이고 발행 전 중단은 시도 이력에 남겼다. 두 프로젝트의 컨테이너·볼륨·네트워크는 각각 0개, checkpoint 경로는 비어 있고 잠금은 해제됐다. 기존 PostgreSQL은 정상 실행 중이었다. [시작 조건](../runs/m6/ext4-readiness.jsonl) · [smoke 정리](../runs/m6/runtime-checkout/runs/smoke/20261127t061448z-7213c8/raw/down.log) · [대표 정리](../runs/m6/runtime-checkout/runs/confirmation/20261127t061804z-9de2b6/raw/down.log)

### 남은 검증과 위험

- **완료.** R4 근거 패키지, 분석 수정과 회귀 검사, 깨끗한 체크아웃의 smoke와 대표 run, 기존 원본 기반 재생성, 관련 로컬 자원 정리.
- **부분 증거.** E1/E2의 안정 하한, E3의 한 부하에서의 집중 관측, E4의 같은 부하 비교. M1 초기 소스 및 일부 중간 분석·감사 소스는 기록된 해시를 확인했다. 해당 파일의 바이트를 담은 Git 객체가 없어 그 버전의 재빌드는 미검증이다.
- **차단 항목.** R4 필수 항목의 차단은 없다. 더 높은 부하의 최대 capacity, 장애 복구, multi-TM, 계측 제거 효과, 운영 SLO 충족, state의 직접 메모리와 개별 operator CPU는 NOT RUN 또는 N/A다. 로컬 `runs/`는 Git에서 제외된다. 프로젝트의 마지막 마일스톤이다.

이하 단계 기록은 각 단계 종료 시점의 상태다.

## M5 · PASS · R1–R3 / E4

2026-11-27 KST. M4 원본 재감사 `python3 scripts/e3_report.py` exit 0. 80% hot key·4,700 events/s에서 기존 keyed P=2/4가 각각 3/3 안정이었던 인계를 확인했다. E4는 같은 목표 입력과 CPU에서 네 구조를 비교했다. 새 JAR로 A/B까지 재측정했다. 장기 12회 모두 비교 유효, 10회 안정·2회 유효 불안정이다. 총 22,560,000건과 최종 974,080행의 전수 대조에서 오류 0건이었다. M5에서 종료했다. [인계 근거 6회](../runs/e3/derived/evidence.json) · [M5 사전 계획](M5-PROTOCOL.md) · [E4 보고서와 원본 run ID](../runs/e4/derived/report.md)

### 실제 graph와 정확성

Flink 1.20.5, TM 1개·실효 quota 2코어·3 GiB, 8 slots 중 4점유, maxParallelism 128, chaining 해제, Source/Parse P=4, Writer/Committer P=1을 확인했다. A와 B는 원래 key HASH 집계 P=2/4다. C는 (key,salt) HASH → partial P=4 → 원래 key HASH → merge P=2다. D는 Parse에서 FORWARD → subtask-local partial P=4 → 원래 key HASH → merge P=2다. C/D의 정상 경로는 창 종료 시 count/sum/check delta 1개를 보내고 삭제한다. D의 checkpoint는 열린 버킷을 snapshot한다. 원본당 65,536 rounds, 5초 창과 watermark, Kafka 8+8 partitions, 128 B, seed별 입력 명세를 유지했다. [실제 edge별 계수](../runs/e4/derived/edges.csv) · [계측 경계](METRICS.md#e4의-원본-처리와-부분-집계-비용)

네 Kafka/Flink 유한 fixture가 본 부하 이전에 통과했다. 각 307건 중 300건 적용, 고의 late 7건 거부, 최종 11개 key/window의 누락·추가·중복·값 불일치 0건이었다. 균등·집중 블록, 경계 ±1 ms와 같은 시각, 음수·순서역전·빈 창을 검사했다. Partition 7은 빈 split이고 6은 멈췄다가 재개했다. D에서 세 local subtask의 watermark가 10,999 ms이고 global이 4,000 ms일 때 예외 원본 5건이 global에서 수용됐다. terminal watermark에서 마지막 [30,000, 35,000) ms 창도 확인했다. 본 부하는 독립 Java 참조기로 원본 전체를 재계산했고 late·예외 수용은 모두 0건이었다. [네 fixture와 run ID](../runs/e4/derived/fixtures.csv) · [D watermark와 수용 계수](../runs/fixture/20261127t035426z-85f2ff/raw/straggler-progress.json) · [본 부하 전수 대조](../runs/e4/derived/runs.csv)

### 같은 actual input에서의 비용

정상 구간은 300초이며 actual ACK는 4,699.957–4,700.083 events/s다. 동일 seed의 18쌍 모두 상대 차이 ≤0.00206%였고, epoch를 정규화한 참조 결과가 일치했다. 표는 각 run을 먼저 계산한 후의 세 seed 중앙값이다. Busy는 원본을 처리하는 단계에서 가장 바쁜 subtask의 평균이다. [짝별 actual과 run ID](../runs/e4/derived/pairs.csv) · [중앙값 및 범위](../runs/e4/derived/cells.csv)

|군|안정/유효|적용 events/s|최대 Busy ms/s|적용 / 가시성 p99 ms|TM CPU-s/백만 원본|HASH B/원본|full checkpoint KiB|
|---|---:|---:|---:|---:|---:|---:|---:|
|A 기존 P2|3/3|4,700.00|866.00|203 / 1,430|249.67|184.11|66.05|
|B 기존 P4|2/3|4,700.30|818.23|187 / 1,439|253.06|184.22|57.82|
|C salted partial|2/3|4,699.84|436.93|192 / 1,500|251.38|191.76|154.18|
|D local partial|3/3|4,700.10|245.47|182 / 1,491|250.02|7.38|107.50|

C의 hot key는 salt 4개가 실제 subtask 2와 3에 두 개씩 모였다. D는 원본을 상류 네 subtask에서 처리했다. C/D가 내보낸 partial은 각각 560.16/560.08 records/s였다. D의 HASH records/원본은 0.119, A는 1.000이었다. 다만 D의 첫 FORWARD도 직렬화·전송된다. 전체 edge의 local B/원본은 A 331.90, D 339.25였고 remote는 모두 0 B였다. D에서 원본 작업 집중과 HASH 전송량이 줄었지만 TM CPU 절감은 관측되지 않았고 full checkpoint와 최종 가시성 p99는 커졌다. 초당 처리량은 공통 입력 수준이었다. [salt별 실측](../runs/e4/derived/hot-salts.csv) · [subtask 입력·Busy·BP·활성 상태](../runs/e4/derived/subtasks.svg) · [CPU·shuffle·flush](../runs/e4/derived/cost.svg) · [지연 분포](../runs/e4/derived/latency.svg) · [checkpoint·메모리](../runs/e4/derived/state.svg)

모든 run이 정상 구간 checkpoint 10회를 완료했다. B/C seed 42 두 건은 발행 전 각각 약 8.1초/6.1초에 Source 초기 배치 중 checkpoint 트리거가 한 번 실패해 유효 불안정으로 유지했다. 반복 교체는 0회다. A/D는 이 부하에서 3/3 안정 하한을 확보했다. B/C는 같은 기준의 3/3 하한이 N/A다. E3가 승인된 입력 상단에서도 포화하지 않아 variant별 최대 capacity 탐색은 사전 배정에서 제외했다. 최대 capacity·속도 향상 배수, 직접 state 메모리, incremental checkpoint와 flush/merge 단독 CPU는 N/A다. [B 원본 로그](../runs/confirmation/20261127t044456z-b98d97/raw/compose.log) · [C 원본 로그](../runs/confirmation/20261127t043714z-b644e0/raw/compose.log) · [처리량·안정](../runs/e4/derived/throughput.svg)

### 실행·재현과 감사 이력

- 신규/변경 파일은 `src/main/java/bench/{Job,LocalPartial,FixtureIO}.java`, `scripts/{run,analyze,e2_controls,e3_report,e4,e4_fixture,e4_report}.py`, `tests/test_e4.py`, `docs/{M5-PROTOCOL,METRICS,STATUS}.md`다. `bash scripts/build.sh`의 첫 빌드는 타입 선언 오류로 exit 1, Flink 1.20.5의 byte 배열 타입을 수정한 재빌드는 exit 0 및 WorkloadProbe PASS였다. 네 군에 배포한 JAR SHA-256은 `c08f04aeb463464899e7d5632e21bdaa6efaffbfd75930bc5adf9730638014cd`다.
- `python3 scripts/e4_fixture.py` exit 0 후 `python3 scripts/e4.py`로 원래 배정 순서를 실행했다. 첫 run 직후 과거 E3의 VM 총 RAM과 4,096 B 차이가 나서 사후 감사가 exit 1이었다. 발행 전의 E4 fixture 4회와 모든 E4 본 run의 VM 실측값은 10,429,935,616 B로 동일했다. 배정 원본을 보존하고 감사 코드의 변경 해시를 별도 봉인했다. 첫 C run은 동일 JAR·collector·분석·실효 자원에서 수행했으므로 다시 감사해 포함했다. Windows 가용 RAM 시작 기준 미달로 360초 대기 만료 exit 1이 한 번 있었다. 프로젝트 파일의 읽기 캐시 반환을 요청했고, 기준 회복 후 재개는 exit 0이었다. [원배정](../runs/e4/plan.json) · [감사 수정 기록](../runs/e4/host-audit.json) · [실행 일지](../runs/e4/campaign.jsonl)
- 장기 runner 합계 92.0분, 첫 시작부터 마지막 정리까지 102.3분이었다. 최저 가용 Windows/WSL RAM은 3.07/5.76 GiB, run별 Kafka 사용 최댓값은 287.47 MiB였다. fixture·본 부하 raw 588개 해시, 각 run의 컨테이너·네트워크·볼륨 정리, 빈 checkpoint 디렉터리와 해제된 실행 잠금을 확인했다. `python3 -m unittest discover -s tests -v` 22개 통과, `git diff --check` exit 0이다.
- `python3 scripts/e4_report.py --regenerate`가 원본에서 판정·비교 자료를 재생성한다. 안정 비율 집계에서 0/1 판정의 중앙값을 사용한 표시 오류를 안정 수/유효 수로 수정해 재생성했다. 최종 exit 0, fixture 4개·장기 12/12회·짝 18/18개다. 같은 봉인 배정에서 `python3 scripts/e4.py`를 재개하면 완료 셀은 재감사하고 신규 발행을 생략한다. M6는 NOT RUN이다. [재생성 보고서](../runs/e4/derived/report.md)

### 재개 시 최종 확인과 M6 인계

재개 시점에 M5 구현과 측정은 완료되어 있었다. 추가 발행 0회다. 일지의 12개 launch와 12개 정상 종료를 봉인된 순서·manifest에 대응시켰다. 읽기 전용 감사에서 raw SHA-256 588개, 실물 graph·자원 설정, 974,080개 최종행의 key/start/end/count/sum/check·유일성·partition을 다시 확인했다. 18쌍의 actual·참조 결과, 셀 표의 중앙값·안정 비율, 비교 SVG 6개·run SVG 12개와 보고서 링크도 검증했다. 분석 프로세스는 exit 0으로 종료했고 실행 잠금 2개가 해제됐다. Docker에서 E4 프로젝트 16개의 잔여 컨테이너·볼륨·네트워크는 각각 0개였다. 최종 판정은 **M5 PASS**, M5 관련 미해결 오류와 추가 사용자 결정은 없다.

M6가 별도 요청되면 [run별 원본 색인](../runs/e4/derived/runs.csv), [seed별 비교](../runs/e4/derived/pairs.csv), [비용과 지연의 절충](../runs/e4/derived/report.md), [호스트 감사 수정](../runs/e4/host-audit.json)을 인계한다. A/B와 C/D 모두 같은 새 JAR의 측정값을 사용한다. 집중 완화·HASH 전송 절감과 전체 local 전송·CPU·가시성 지연을 구별하고, B/C의 발행 전 실패를 포함한 안정 판정과 capacity 상한 미측정을 유지한다. `runs/`의 증거는 Git 추적에서 제외된 이 작업공간에 보존되어 있다. M0 배정에서 발행된 smoke/pilot/탐색/확증은 누적 83/85회다. M6에 배정한 짧은 1회와 장기 1회는 NOT RUN이다. [승인 배정](DESIGN.md)

## M4 · PASS · R1–R3 / E3

2026-11-26 22:26–2026-11-27 01:41 KST. `python3 scripts/e2_report.py` exit 0으로 M3 PASS와 연결된 원본 802개의 SHA-256을 확인했다. 인계 근거인 E1 전체 P=2/4의 4,200 events/s는 각 seed 41/42/43에서 안정 판정받았다. 해당 6회 원본 180개의 SHA-256, 실효 quota·graph·배치와 정합성을 별도로 대조했다. E3는 입출력 여유로 검증된 상한인 4,700 events/s에서 인계 자원과 graph를 직접 시험했다. [E2 재감사](../runs/e2/derived/report.md) · [E1 기준 run](../runs/e1/derived/capacity.csv) · [M4 사전 프로토콜](M4-PROTOCOL.md)

50%·P=4 탐색 1회와 5개 조건×3 seed의 장기 15회를 완료했다. 총 16회 유효였으며, 장기 14회는 VALID_STABLE, 1회는 VALID_UNSTABLE이다. 발행 전 ABORTED 1회를 포함한 원본 541개를 해시 검증했고, 전체 28,787,500건의 ACK·keyed 입력과 독립 참조기의 전체 key/window 출력이 일치했다. 공통 정상 구간은 300초다. 장기 actual은 4,699.957–4,700.037 events/s, 30개 seed 쌍의 최대 상대 차이는 0.00163%였다. 같은 분포에서 P만 바꾼 모든 쌍의 전체 key×partition ACK 계수가 일치했다. [봉인 배정](../runs/e3/plan.json) · [run별 원본·판정](../runs/e3/derived/run-index.csv) · [seed별 비교](../runs/e3/derived/pairs.csv)

### 고정 자원과 실제 집중

Flink 1.20.5, Kafka connector 3.4.0-1.20, broker 3.9.1, JDK 17, Docker Desktop 29.4.0/cgroup v2로 실행했다. TM 1개, `cpu.max=200000 100000`, 3 GiB, cpuset 0–11, 고정 JVM/GC, 8 slots 중 4점유, maxParallelism=128과 chaining 해제를 확인했다. Source/Parse P=4, Writer/Committer P=1이었다. keyed P=2/4에서 edge는 각각 FORWARD → HASH → REBALANCE → FORWARD로 같았다. 정상 구간 TM 실사용은 1.151–1.211코어였다. [자원·graph·배치 검증](../runs/e3/derived/evidence.json)

Kafka 파티션별 실제 ACK는 장기 전체에서 587.493–587.507 events/s, 최대 CV는 0.00000284였다. 파티션은 key와 독립인 event ID modulo 8로 나눴다. Source 네 subtask가 각각 파티션 두 개를 읽었고, Source 출력률 최대 CV는 0.0000183이었다. Flink key-group 94에는 key 0·194·411·446이 함께 매핑됐다. key 0의 실제 처리 위치는 P=2의 subtask 1, P=4의 subtask 2였다. key 0 보유 subtask에는 각각 다른 키 500개와 240개가 배정됐다. 모든 실행에서 소유권은 run 동안 유지됐으며 재시작은 0회였다. [실제 key histogram](../runs/e3/derived/keys.svg) · [key별 매핑](../runs/e3/derived/keys.csv) · [partition·소유권](../runs/e3/derived/partitions.csv) · [Source 차트](../runs/e3/derived/source-subtasks.svg)

| 분포 · keyed P | 안정/유효 | key 0 ACK | key 0 보유 subtask 입력 | keyed 입력 CV | 최대 평균 keyed Busy (ms/s) | 처리 p99 (ms) | read backlog (건) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 균등 · 2 | 2/3 | 0.101% | 48.96% | 0.021 | 489.05 | 193 | 19.08 |
| 균등 · 4 | 3/3 | 0.101% | 23.54% | 0.052 | 271.85 | 193 | 17.81 |
| 50% · 2 | 3/3 | 49.98% | 74.48% | 0.490 | 709.25 | 216 | 16.39 |
| 80% · 2 | 3/3 | 79.98% | 89.83% | 0.797 | 848.60 | 203 | 18.93 |
| 80% · 4 | 3/3 | 79.98% | 84.69% | 1.379 | 806.15 | 192 | 17.97 |

표는 장기 유효 3회에서 각 run의 정상 구간 지표를 먼저 계산한 뒤 구한 셀 중앙값이다. P=2→4에서 최대 평균 Busy의 seed별 감소폭 중앙값은 균등 219.32 ms/s, 80% 41.92 ms/s였다. 80%에서는 key 0이 한 subtask에 유지됐고 그 subtask에 함께 배정된 다른 키의 양이 줄었다. 장기 전체 적용률 범위는 4,699.695–4,700.626 events/s다. Source·Parse·Keyed·Writer의 subtask별 평균 BP 최댓값은 모든 run에서 0 ms/s였고, read backlog 기울기는 −0.036~+0.004 events/s였다. 80% 두 P 모두 세 번 안정 처리했다. 이 부하에서 작업 집중은 확인됐고 반복된 keyed capacity 제한은 관측되지 않았다. 최대 지속 capacity는 N/A다. [subtask별 입력·Busy·BP](../runs/e3/derived/keyed-subtasks.svg) · [불균형](../runs/e3/derived/imbalance.svg) · [P 증가 효과](../runs/e3/derived/parallelism.svg) · [처리량](../runs/e3/derived/throughput.svg) · [처리·가시성 p50/p95/p99](../runs/e3/derived/latency.svg) · [backlog·committed lag](../runs/e3/derived/backlog.svg)

균등·P=2·seed 43 `20261126t163350z-5eb5e4`에서 발행 약 6.4초 전, Source 초기 배치 중 첫 checkpoint 트리거가 실패했다. 이후 정상 구간 checkpoint 10회 완료, 전체 결과 정합성 통과, read backlog 기울기 −0.021 events/s였다. 공통 판정은 run 전체 checkpoint 실패 0회를 요구해 VALID_UNSTABLE을 유지했다. 유효 자료로 같이 공개했고 교체 실행은 0회다. [해당 원본](../runs/confirmation/20261126t163350z-5eb5e4/manifest.json) · [Flink 로그](../runs/confirmation/20261126t163350z-5eb5e4/raw/compose.log)

### 실행과 재현

- 기존 결정적 생성기·정답기를 재사용했다. `--key-audit`는 실제 Kafka 성공 ACK와 keyed 함수의 입력을 작은 메모리 histogram으로 계수하고 종료에 기록한다. 변경 파일은 `src/main/java/bench/{Driver,Job,Workload}.java`, `scripts/{run,e2_controls,e3,e3_controls,e3_report}.py`, `tests/test_e3.py`, `docs/{M4-PROTOCOL,METRICS,STATUS}.md`다. [지표와 관측 경계](METRICS.md#e3-key와-kafkaflink-부하-대조)
- 최초 `scripts/build.sh` 직접 호출은 실행 비트가 없어 exit 126이었다. `bash scripts/build.sh`는 exit 0과 `WorkloadProbe PASS`였다. `python3 -m unittest discover -s tests -v` 20개 통과, `git diff --check` exit 0이다. 탐색 `20261126t132631z-f0ddec`는 exit 0, 587,500건 정합성과 실제 4,700.078 ACK/s 및 50.018% 집중률을 확인했다. 50%·P=4의 300초 장기 반복은 승인 배정에서 NOT RUN이다. [탐색 원본](../runs/exploration/20261126t132631z-f0ddec/manifest.json)
- `python3 scripts/e3.py campaign`은 시작 조건 대기 만료 6회와 균등·P=2 발행 전 중단 `20261126t140915z-3b54e5` 1회에서 exit 1이었다. 과거 E1·E2 원본 파일에 `POSIX_FADV_DONTNEED`를 적용해 프로젝트의 읽기 캐시 반환을 요청했고 Linux `Cached`가 약 317 MiB 감소했다. 시작 기준이 회복된 뒤 동일 배정에서 재개했다. 마지막 재개는 `/tmp/flink-e3-resume.JA7pzD.py`로 발행 전 자원 실패만 다시 실행했고 exit 0이었다. runner 합계 118.5분, 자원 대기를 포함한 첫 기동부터 마지막 정리까지 195.0분이었다. 정상 구간 최저 Windows/WSL 가용 RAM은 2.90/5.73 GiB였고 Kafka 최대는 287.51 MiB였다. [시작 조건과 확증 일지](../runs/e3/confirmation.jsonl) · [자동 재개 일지](../runs/e3/supervisor.jsonl)
- `python3 scripts/e3_report.py --regenerate` exit 0으로 원본에서 판정과 요약을 다시 생성한다. 공통 run 도표 16개, E3 비교 도표 9개와 보고서 링크를 검증했다. Docker 조회에서 남은 프로젝트 컨테이너·볼륨·네트워크 0개, 체크포인트 임시 파일 0개와 실행 잠금 해제를 확인했다. 같은 배정 재개는 봉인된 JAR과 소스 해시가 맞는 환경에서 `python3 scripts/e3.py campaign`으로 수행한다. [E3 보고서](../runs/e3/derived/report.md)

### E4 인계

80% 단일 key 0, 실제 입력 약 4,700 events/s, seeds 41/42/43, 1,024 keys, 128 B, 원본당 65,536 rounds, 5초 window, Kafka 8+8 partitions와 event ID modulo 8을 유지한다. TM 1개·2코어 상당·3 GiB, 8 slots, Source/Parse P=4, Writer/Committer P=1, 기준 keyed P=2와 확장 P=4를 인계한다. P=2의 실제 ACK/s 중앙값과 범위는 4,700.003 [4,699.957–4,700.037], P=4는 4,699.990 [4,699.960–4,700.000]이다. 승인된 입력·집중 상단에서 80% 군의 포화가 관측되지 않아 E4는 동일 부하의 성능과 비용을 비교하는 탐색으로 제한한다. M5는 M4 PASS 이후 별도 요청에 진입 가능하며 현재 미실행이다. [E4 근거 run ID와 실제 입력률](../runs/e3/derived/evidence.json)

## M3 · PASS · R1–R3 / E2

2026-11-26 KST. `python3 scripts/e1_report.py` exit 0. E1 24개 시도의 원본 700개 파일과 발행된 23회 판정을 다시 대조하여 M2 PASS와 keyed-window 후보를 확인했다. E1과 같은 JAR·워크로드·계측 코드 및 고정 Docker 이미지를 사용했다. Docker Desktop 29.4.0/cgroup v2, x86_64, 12 vCPU, RAM 10,429,939,712 B를 재확인했다. [M2 증거](#m2--pass--r1r3--e1) · [M3 프로토콜](M3-PROTOCOL.md)

`python3 scripts/e2.py campaign`의 승인 배정은 짧은 점검 1회, 장기 21회다. 봉인된 E2 시도 24회 중 검증을 통과한 유효 실행은 22회다. run 상태는 ABORTED 2회, VALID_STABLE 22회이며 전체 정합성이 확인된 신규 원본은 34,067,500건이다. 장기 정상 구간은 각 checkpoint 10회 완료·실패 0회였고 각 run의 프로젝트 리소스 정리도 확인했다. 신규 runner 실행 시간 합계는 164.0분이며 시작 조건 대기는 별도다. E1 원본 6회는 baseline의 4,700과 전체 P=2의 4,200 안정점으로 연결했다. 신규와 재사용 원본 802개 파일을 해시 검증했다. [배정](../runs/e2/plan.json) · [짧은 점검](../runs/e2/exploration.jsonl) · [확증 일지](../runs/e2/confirmation.jsonl) · [run과 원본](../runs/e2/derived/run-index.csv)

### 실제 적용과 같은 입력률 비교

Source·Parse·Keyed·Writer·Committer의 실제 graph, maxP=128, chaining 해제와 배치를 대조했다. TM 단일 인스턴스, 8 slots, 3 GiB, cpuset 0–11, JVM APC=2/G1을 공통으로 사용했다. 확인한 TM cgroup quota는 `200000 100000`, `400000 100000`다. 점유 슬롯은 최대 P에 따라 1 또는 2였다. keyed P만 높인 targeted/both의 keyed→Writer는 REBALANCE였다. [run별 구성·Busy/BP·checkpoint](../runs/e2/derived/evidence.json)

| 조건 | TM quota / Source·Keyed·Sink P | 3,700 실제 ACK/s | 실제 TM CPU-s/백만 applied | 처리량/할당 코어 | keyed Busy (ms/s) | 안정 하한 (events/s) |
|---|---|---:|---:|---:|---:|---:|
| baseline | 2 / 1·1·1 | 3,700.02 | 235.20 | 1,850.09 | 765.73 | ≥4,699.99 |
| targeted | 2 / 1·2·1 | 3,699.97 | 235.05 | 1,850.01 | 392.58 | ≥4,699.99 |
| cpu | 4 / 1·1·1 | 3,699.99 | 235.21 | 925.20 | 766.40 | ≥4,699.99 |
| both | 4 / 1·2·1 | 3,700.01 | 235.44 | 925.09 | 392.62 | ≥3,700.01 |
| all | 2 / 2·2·2 | 3,700.02 | 243.67 | 1,850.16 | 389.47 | ≥4,200.00 |

- 3,700 events/s에서 seed별 최대 actual 차이 0.0021%였다. 안정성 기준을 통과한 최소 검증 quota는 2코어 상당이며 조합은 baseline, targeted, all이다. [paired 비교](../runs/e2/derived/pairs.csv)
- 4,700 events/s에서 seed별 최대 actual 차이 0.0016%였다. 안정성 기준을 통과한 최소 검증 quota는 2코어 상당이며 조합은 baseline, targeted이다. [paired 비교](../runs/e2/derived/pairs.csv)
- 3,700 events/s, targeted → all. 최대 subtask 평균 keyed Busy는 392.6 → 389.5 ms/s였다. 실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 +3.00%였다. 범위는 +2.58~+5.02%였다. parse/keyed/Writer BP 중앙값은 0.0/0.0/0.0 → 0.0/0.0/0.0 ms/s였다. 수신 shuffle local B/applied는 332.49 → 332.59였다. [paired run ID와 수치](../runs/e2/derived/pairs.csv)
- 4,700 events/s, baseline → targeted. 최대 subtask 평균 keyed Busy는 954.3 → 489.2 ms/s였다. 실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 +0.09%였다. 범위는 -0.30~+0.18%였다. parse/keyed/Writer BP 중앙값은 0.0/0.0/0.0 → 0.0/0.0/0.0 ms/s였다. 수신 shuffle local B/applied는 331.71 → 331.73였다. [paired run ID와 수치](../runs/e2/derived/pairs.csv)
- 4,700 events/s, baseline → cpu. 최대 subtask 평균 keyed Busy는 954.3 → 952.0 ms/s였다. 실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 -0.20%였다. 범위는 -0.57~+0.57%였다. parse/keyed/Writer BP 중앙값은 0.0/0.0/0.0 → 0.0/0.0/0.0 ms/s였다. 수신 shuffle local B/applied는 331.71 → 331.72였다. [paired run ID와 수치](../runs/e2/derived/pairs.csv)
- 공통 상한 4,700 events/s 내에서 장기 불안정 상단을 확보하지 못한 경우 최대 capacity와 CPU 증설 대비 최대 capacity 개선율은 N/A로 남겼다. 전체 P=2의 4,700과 both의 3,700 초과는 장기 미배정이다. 기준군의 높은 Busy와 targeted의 감소는 단일 keyed subtask의 여유 차이를 보여주며 포화 경계의 이동은 미확인이다. [capacity 및 세 반복 범위](../runs/e2/derived/capacity.csv) · [capacity 그래프](../runs/e2/derived/capacity.svg)
- 신규 장기 정상 구간 최저 가용 RAM은 WSL 5.78 GiB, Windows 3.44 GiB였다. 실행 중 Kafka 최대는 287.40 MiB였다. [run별 자원과 정리](../runs/e2/derived/run-index.csv)

### 실행과 재현

- 첫 `python3 scripts/e2.py campaign`은 장기 2회 정리 뒤 Windows 가용 메모리 시작 기준 4 GiB가 360초 안에 회복되지 않아 exit 1이었다. 두 차례 `confirmation --resume`은 장기 9회와 10회 뒤 같은 시작 검사로 각각 exit 1이었다. 같은 배정과 보호 기준으로 미실행 점을 재개했다. 시작 검사 대기 만료와 발행 전 자원 미달을 재시도했고 마지막 `python3 scripts/e2.py confirmation --resume`은 exit 0이었다. [시작 조건과 실행 일지](../runs/e2/confirmation.jsonl) · [최종 재개 로그](../runs/e2/resume-SAXPUV.log)
- 두 시작 검사 사이 자원 기준 미달로 발행 0건에 그친 시도 2회의 원본과 제외 사유를 보존했다. 같은 조건의 발행된 반복은 독립적으로 집계했다. 분석기는 발행 전 중단을 반복 수와 분리하도록 수정하고 회귀 테스트를 추가했다. [20261126t104224z-da7100](../runs/confirmation/20261126t104224z-da7100/manifest.json) · [20261126t110539z-494a4b](../runs/confirmation/20261126t110539z-494a4b/manifest.json)
- 변경 파일은 `scripts/e2.py`, `scripts/e2_controls.py`, `scripts/e2_report.py`, `tests/test_e2.py`, `docs/M3-PROTOCOL.md`, `docs/METRICS.md`, `docs/STATUS.md`다. 기존 runner·판정·JAR을 사용하여 E1 원본 재사용 조건과 정답 기준을 유지했다.
- `python3 scripts/e2_report.py`, `python3 -m unittest discover -s tests -v`, Python compileall, `git diff --check` exit 0. 단위 테스트 16개가 통과했고 SVG 33개의 XML 및 결과 보고서 상대 링크를 확인했다. Java 재빌드 및 별도 복구 실험은 NOT RUN이다.
- 기존 원본에서 `python3 scripts/e2_report.py`로 재생성한다. 같은 배정을 받은 새 작업공간에서는 E1 확인 원본과 고정 JAR을 갖춘 뒤 `python3 scripts/e2.py campaign`, `python3 scripts/e2_report.py` 순으로 실행한다. [실험 보고서](../runs/e2/derived/report.md) · [CPU 효율](../runs/e2/derived/efficiency.svg) · [Busy/BP](../runs/e2/derived/operators.svg) · [지연](../runs/e2/derived/latency.svg)
- 2026-11-26 KST 세션 재개 감사에서 봉인 배정과 실제 발행 순서, E1 원본 700개와 E2에 연결된 원본 802개의 SHA-256, 유효 run 28개의 구성·정합성·정리 상태, seed별 비교 39쌍, capacity 표, SVG 33개와 보고서 링크를 재검증했다. 실행 잠금은 모두 해제 상태였고 남아 있는 벤치마크 프로세스·컨테이너·볼륨·네트워크는 0개였다. 단위 테스트 16개와 `git diff --check`가 다시 통과했다. 승인된 M3 발행 배정은 소진됐으며 추가 발행은 0회다. [확증 일지](../runs/e2/confirmation.jsonl) · [감사 근거](../runs/e2/derived/evidence.json)

### E3 인계

E3의 기준 자원은 TM 1개, quota 2코어 상당과 8 slots, 3 GiB다. E2에서 이 quota로 공통 3,700을 처리했고 baseline/targeted는 4,700도 검증했다. keyed 기준 P=2, 확장 P=4를 선택한다. P=2로 시작해 keyed subtask 간 편차를 관측할 수 있고, E1 전체 P=2·4는 같은 quota에서 각각 4,200을 3/3 안정 처리했다. Source/Parse P=4와 sink P=1을 고정하면 두 keyed P에서 keyed→Writer는 REBALANCE가 예상되고 최대 operator P는 4로 같아 점유 slot 조건도 맞출 수 있다. 이 조합의 실제 topology와 uniform 안정성 검사는 E3 gate의 근거가 된다. E3 실행은 0회다. [E1 안정 하한](../runs/e1/derived/capacity.csv) · [E2 결과](../runs/e2/derived/report.md)

## M2 · PASS · R1–R3 / E1

2026-11-26 KST. M1의 12개 manifest와 원본 299개 파일의 SHA-256을 대조했다. 유효 요약 8개를 별도 임시 디렉터리에 재생성하여 판정, 실제 처리율, 추세, 정합성 및 지연이 일치함을 확인했다. E1에 사용한 작업 JAR의 SHA-256은 M1 최종 pilot과 같은 `e8e80a3203971fb38ed981072dcb3d986ce17e2811b874cd711d49dbbe4fe44a`다. 실행 환경은 Docker Desktop 29.4.0, cgroup v2, x86_64, 12 vCPU, WSL MemTotal 10,429,939,712 B다. [M1 근거](#m1--pass--r1r3)

탐색 8회와 300초 독립 확증 15회를 끝냈다. 발행한 23회 모두 `VALID_STABLE`이며, 사후 oracle에서 전체 원본 28,950,000건과 run별 집계 결과가 일치했다. 장기 정상 구간 checkpoint는 각 10회 완료, 실패 0회였다. R1의 공통 workload와 runner, R2의 수집·봉인, R3의 고정 판정과 E1의 반복·산출물 계약을 검증했다. 입출력 여유로 정한 시험 상한까지 불안정점이 관측되지 않아 R3의 하한 보고를 적용했다. [M2 프로토콜](M2-PROTOCOL.md) · [탐색 계획](../runs/e1/exploration-plan.json) · [확증 계획](../runs/e1/confirmation-plan.json) · [결과 보고서](../runs/e1/derived/report.md)

### 측정 결과

TM 1개, 8 slots, cgroup `200000 100000`, 메모리 3 GiB, cpuset 0–11로 고정했다. 모든 비교에서 source·parse·keyed·sink Writer/Committer의 P만 함께 변경했다. 실제 graph와 배치, HASH/FORWARD edge, maxParallelism 128, checkpoint 설정과 빈 Kafka 토픽을 run별로 검산했다. 아래 actual은 가장 높은 3/3 안정점의 ACK/s 중앙값과 범위다. CPU와 Busy는 모든 P가 공유한 4,200 events/s의 3회 중앙값이다.

| 전체 P | 안정 하한 및 actual 범위 (events/s) | 4,200에서 처리 완료 (events/s) | 4,200에서 TM 사용 코어 | 4,200에서 최대 subtask 평균 keyed Busy (ms/s) |
|---|---:|---:|---:|---:|
| 1 | ≥4,699.99 [4,699.98–4,700.07] | 4,200.42 | 0.969 | 864.4 |
| 2 | ≥4,200.00 [4,199.96–4,200.04] | 4,200.29 | 1.010 | 442.6 |
| 4 | ≥4,200.00 [4,199.97–4,200.03] | 4,199.93 | 1.110 | 245.9 |
| 8 | ≥4,200.04 [4,199.96–4,200.07] | 4,199.65 | 1.321 | 144.7 |

4,200의 P 간 seed별 actual 최대 차이는 약 0.0021%였다. 같은 부하에서 전체 P가 클수록 keyed의 가장 바쁜 subtask는 덜 바빴고 TM CPU 사용량은 증가했다. P=1만 4,700을 검증했으므로 최고 시험점의 차이로 P별 capacity 순위를 정할 수 없다. 불안정 상단, 포화 시계열, capacity speedup, 증분 개선율 및 병렬성 효율은 N/A다. 확장 둔화는 미관측이다. [Capacity 그래프](../runs/e1/derived/capacity.svg) · [Capacity 수치](../runs/e1/derived/capacity.csv) · [run별 결과와 원본 연결](../runs/e1/derived/run-index.csv)

### E2 조건과 입출력 해석

- P=1·4,700 장기 세 run `20261126t040427z-d56d9e`, `20261126t045817z-7e78e9`, `20261126t052121z-17be10`에서 rawApplied는 4,700.06–4,700.48 events/s, 읽기 backlog 기울기는 −0.054~−0.041 events/s, 닫힌 window 잔여 기울기는 0이었다. keyed Busy는 953.1–954.6 ms/s, TM 실사용은 1.057–1.060코어였다. source/parse와 keyed/Writer/Committer의 평균 BP는 모두 0 ms/s였다. [상단 후보 시계열 예시](../runs/confirmation/20261126t040427z-d56d9e/derived/e1-series.svg) · [세 반복의 지표](../runs/e1/derived/report.md#병목과-e2-조건)
- M1의 broker-only 및 P=1/8 relay가 약 6,000 events/s를 안정 처리했다. E1의 Kafka와 client 평균 사용률 최대는 각각 0.378/1.25, 0.140/1.00코어였고 source·sink BP와 닫힌 window의 누적 증가가 관측되지 않았다. 그 범위에서 입출력 포화 증거가 없다. P=2/4의 독립 relay 상한 시험은 NOT RUN이다. [M1 대조군](#m1--pass--r1r3) · [E1 run 지표](../runs/e1/derived/run-index.csv)
- E2 병목 **후보**는 `keyed-window`다. 단일 keyed subtask의 높은 Busy와 4,200에서 전체 P 증가에 따른 keyed Busy 감소를 근거로 **P0/P1=1/2**를 선정했다. C0/C1은 M1에서 실효 quota를 확인한 **2/4코어 상당**이다. TM 1개·8 slots·3 GiB와 JVM 설정을 유지하고, targeted 군에서는 나머지 operator P를 1로 고정한다. 전체 P=2 대조도 포함한다. [C0/C1 근거](DESIGN.md#m1에서-고정한-e1-시작-조건) · [E2 결정 원본](../runs/e1/derived/evidence.json)
- E2 공통 목표는 3,700 events/s다. 기준 P의 가장 높은 안정점 실제 최솟값의 80%를 100 events/s 단위로 내렸다. 높은 부하의 비교 후보는 4,700 events/s다. 이 점에서 E1 기준군이 안정이므로 과부하에서 안정으로 전환됐다는 비교는 성립할 E1 근거가 없다. M3는 별도 요청에서 공통 부하 효율 비교로 진입 가능하다. M3 실행은 0회다.

### 실행과 재현

- 변경 파일은 `scripts/e1.py`, `scripts/e1_report.py`, `tests/test_e1.py`, `docs/M2-PROTOCOL.md`, `docs/STATUS.md`다. 기존 runner와 판정 코드를 재사용해 새 스택, 자원 검사, 정합성 및 봉인을 유지했다. 새 스크립트가 배정·실행 일지와 E1 비교표·그림을 생성한다.
- `python3 scripts/e1.py exploration`은 첫 run 직후 시작 자원 기준에서 exit 1이었다. `20261126t030334z-fbe6ca`는 발행 0건으로 보존했다. 자원 시작 조건의 회복을 최대 120초 기다리게 하고 `python3 scripts/e1.py exploration --resume`으로 재개했으나 P=2 뒤 Windows RAM이 4 GiB에 도달하지 않아 exit 1이었다. 대기 상한만 360초로 늘린 두 번째 `--resume`은 exit 0으로 탐색 8점을 채웠다. [탐색 및 readiness 일지](../runs/e1/exploration.jsonl)
- 4,200 탐색과 장기 확증 전에 4,700 배정 규칙을 보완했다. 두 인접 P가 4,200에서 안정이면 keyed Busy ≥800 ms/s와 keyed/Writer/Committer BP <100 ms/s를 충족한 최소 P에서 상한을 검증하도록 했다. 과부하 귀속은 기존의 source 또는 parse BP ≥100 ms/s도 요구한다. 안정성 기준, 자원, input 상한 및 반복 수는 유지했다. [P=1·4,200 탐색](../runs/exploration/20261126t035319z-e345e3/derived/summary.json) · [확증 선택 기록](../runs/e1/confirmation-plan.json)
- `python3 scripts/e1.py confirmation --wait-for-exploration` exit 0. 네 P의 4,200과 P=1의 4,700을 seed 41/42/43으로 블록마다 섞은 순서대로 실행했다. 실행 시간 합계는 약 2시간 20분, 첫 기동부터 마지막 정리까지 2시간 52분이었다. 정상 구간 최저 가용 RAM은 WSL 5.77 GiB, Windows 3.50 GiB, 활성 Kafka 최대는 287.2 MiB였다. 모든 프로젝트 자원 정리 검사가 통과했다. [확증 일지](../runs/e1/confirmation.jsonl)
- `python3 -m unittest discover -s tests -v` 11개 통과. `python3 -m py_compile scripts/*.py`, `git diff --check`, `python3 scripts/e1_report.py` exit 0. 원본 700개 파일을 24개 manifest의 해시와 대조하고, 23개 판정을 재생성했다. SVG 24개를 XML로 파싱하고 보고서 링크를 확인했다. Java 재빌드 및 별도 장애 복구는 NOT RUN이다. M1 최종 pilot과 동일 SHA-256의 JAR로 E1 전수를 검증했다.
- 보존 원본에서 `python3 scripts/e1_report.py`로 재생성한다. 별도 배정을 받은 새 작업공간에서 `python3 scripts/e1.py exploration`, `python3 scripts/e1.py confirmation`, `python3 scripts/e1_report.py` 순으로 재현한다. `runs/exploration/<run_id>`와 `runs/confirmation/<run_id>`에서 raw·manifest·결과·시계열을 연결했다. [실험 보고서](../runs/e1/derived/report.md)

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

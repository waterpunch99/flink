# 실제 실행 프롬프트 — Codex CLI

사용법: 아래 각 코드 블록을 하나씩 Codex CLI에 붙여 넣는다. 새 세션에서도 동일 저장소 루트에서 실행한다. 각 단계의 결과와 `docs/STATUS.md`를 확인하고 다음 프롬프트로 넘어간다. M0의 예산 승인은 M1 요청으로 명시한다(범위 변경 시 별도 기록). 공통/상세/실행 계획은 파일을 읽어 적용하도록 하며 중복해서 붙이지 않는다.

## M0 — 전체 프로젝트 설계 및 환경 검증

```text
이 저장소의 Flink Parallelism 실험 프로젝트를 시작한다.
AGENTS.md, docs/REQUIREMENTS.md, docs/MILESTONES.md를 기준으로 M0만 수행하라.

먼저 현재 저장소 및 실제 로컬 실행 환경을 조사하고, 전체 4개 실험의 의존성과 비교 가능성을 고려한 아키텍처·공통 workload·집계 의미·변수 제어·계측·재현 전략을 설계하라. CPU quota와 operator P 독립 제어, Kafka routing과 Flink key 분포 분리, window 정확성, state/shuffle 지표 가용성을 우선 검토하라. 공식 버전 문서와 호환성을 확인하고 필요한 최소 검증을 직접 수행하라.

환경에 맞는 실험 매트릭스, 탐색/확증 범위, 예상 run 수·시간·CPU/메모리·디스크 사용량과 안전 종료 절차를 제안하라. 구현 방식은 자율적으로 선택하되 불필요한 인프라를 추가하지 마라. docs/DESIGN.md와 docs/STATUS.md에 선택 근거, 위험·대응, 검증 결과 및 사용자 승인 항목을 기록하라.

본 구현과 고부하 실험은 시작하지 말고 M0 gate 및 예산/범위 승인을 요청하는 보고로 종료하라.
```

## M1 — 공통 실험 기반 구현 및 pilot

```text
M0에서 합의한 예산과 범위로 M1을 수행하도록 승인한다. AGENTS.md, docs/REQUIREMENTS.md, docs/MILESTONES.md 및 기존 docs/DESIGN.md, docs/STATUS.md를 확인하고 M0 gate가 충족되었는지 검증하라.

R1~R3의 공통 환경, baseline workload, rate-controlled producer, 실행 격리/runner, 원본 metric 수집, 결과 분석 및 정확성 검증 체계를 실제로 구현하라. 기술 선택과 코드 구성은 자율적으로 결정하라. 필요한 테스트를 실행하고 발견한 오류를 수정해 재검증하라.

낮은 부하와 과부하 smoke/pilot을 실행해 데이터 정합성, actual input, 처리량, read backlog와 committed lag, CPU 및 subtask 지표를 검증하라. source/sink headroom과 E4의 state/shuffle 계측 가능성도 확인하라. pilot 결과를 바탕으로 실제 P/부하 후보, 측정 시간, 반복, 안정성/제외 기준을 고정하고 문서화하라. pilot은 본 실험과 구분하라.

M1 gate, 실행 명령, 테스트 및 실측 근거, 미해결 문제를 docs/STATUS.md에 기록하고 종료하라. 실험 1의 본 측정은 아직 수행하지 마라.
```

## M2 — 실험 1: 지속 부하 기반 Capacity

```text
AGENTS.md 및 요구사항/마일스톤/설계/지표/상태 문서를 확인하고 M1 PASS를 검증하라. 이번 요청은 M2(E1)만 수행하는 것이다.

공통 실행 기반을 재사용해 고정 CPU/메모리/실행 조건에서 P별 입력률 탐색과 경계 근방의 독립 확증 반복을 수행하라. 실제 producer rate와 처리 완료 원본 이벤트율, backlog, CPU, backpressure를 근거로 사전에 확정한 안정성 기준을 적용하라. source/sink 포화와 단순한 Flink 병목을 혼동하지 마라.

필요한 기능을 구현하고 테스트·오류 수정·재검증한 뒤 예산 내 본 실험을 직접 실행하라. E1 필수 그래프/표와 run별 raw·manifest·결과 보고서를 생성하라. P별 capacity/경계, speedup 및 둔화 여부를 분석하고 미관측/불확실성을 숨기지 마라.

E2에서 사용할 병목 후보, 기준 P와 자원/확장 조건을 근거와 함께 결정하고 docs/STATUS.md에 M2 gate 및 증거를 기록하라. 다음 단계는 진행하지 마라.
```

## M3 — 실험 2: CPU와 Operator Parallelism

```text
AGENTS.md 및 프로젝트 문서를 확인하고 M2 PASS와 E1 결과를 검증하라. M3(E2)만 수행하라.

E1의 지표로 병목 operator를 선정하고, 고정 CPU에서 병목 P 증가, 고정 병목 P에서 CPU 증가, 동시 증가, 전체 P 증가의 비교를 실제 구성하라. TM CPU quota/slots/graph/chaining을 확인하여 변경 변수가 의도대로 분리되는지 검증하라. 필요한 경우 병목 후보를 대조 실험으로 검증하라.

구현·테스트·오류 수정·재검증을 수행하고 동일 실제 입력률 비교 및 조건별 최대 안정 capacity 비교를 실행하라. 할당 CPU 기준 효율과 실제 CPU-seconds 기준 효율을 구분하고 동일 처리량을 만족시키는 CPU/P 조합, 병목 전후 지표 및 전체 P와 targeted P의 비용 차이를 분석하라. 결과가 가설과 다르면 그대로 보고하라.

E2의 모든 필수 증거/그래프/원본 데이터를 저장하고 E3의 기준 자원·P·확장 P 선정 근거와 M3 gate를 docs/STATUS.md에 기록하라. 다음 단계는 진행하지 마라.
```

## M4 — 실험 3: Hot Key 병목

```text
AGENTS.md 및 프로젝트 문서를 확인하고 M3 PASS와 선정된 기준 조건을 검증하라. M4(E3)만 수행하라.

균등 및 서로 다른 hot key 집중도를 재현 가능한 입력으로 구성하고 실제 key histogram, Kafka partition별 부하 및 Flink key-group/subtask 매핑을 확인하라. source partition 편향과 keyed operator 편향을 분리하라. 고정 자원과 동일 실제 입력률에서 P 및 분포를 비교하라.

필요한 분포/계측 기능을 구현하고 테스트·오류 수정·재검증한 뒤 E3 본 실험을 실행하라. Subtask별 busy/input/backpressure, 전체 처리량·latency·backlog·불균형 및 P 증가 효과를 시각화하라. 집중이 존재하는 것과 capacity를 제한하는 것을 구분하라. 원하는 병목을 강제로 만들어 결론을 확정하지 마라.

E4에 유지할 workload·분포·actual input·CPU/P를 E3 근거에 따라 결정하고, 병목이 미관측이면 탐색 비교로 제한할 이유를 기록하라. E3 필수 결과와 M4 gate를 docs/STATUS.md에 기록하고 종료하라.
```

## M5 — 실험 4: Salting·2단계 집계

```text
AGENTS.md 및 프로젝트 문서를 확인하고 M4 PASS와 E4 기준 조건을 검증하라. M5(E4)만 수행하라.

기존 key 집계, 기존 구조 P 증가, salted key partial→원래 key merge, upstream local partial→global merge의 네 비교군을 실제 graph에서 구별되게 구현하라. 공통 이벤트 처리 의미, window 경계, per-event 작업량, 최종 집계 결과를 유지하라. salt 개수와 부분 집계/flush 구현은 자율적으로 결정하되 차이와 비용을 설명할 수 있어야 한다.

본 부하 측정 전에 독립 참조 집계와 모든 key/window의 최종 count/sum 및 중복/누락, 경계·late event·idle partition·마지막 window flush를 검증하라. 오류를 수정하고 재검증하라. 정확성 통과 조건에 대해 동일 CPU/actual input 비교와 필요한 capacity 탐색을 실행하라. throughput, latency, subtask skew, CPU, state/checkpoint와 shuffle 비용을 구분해 기록하라. 직접 측정 불가능한 값은 proxy 또는 N/A로 공개하라.

E4 필수 결과, 정확성 증거, 성능-비용 trade-off를 저장하고 M5 gate를 docs/STATUS.md에 기록하라. 성능 개선이 없더라도 사실 그대로 보고하라. 다음 단계는 진행하지 마라.
```

## M6 — 통합 검증 및 블로그 근거 자료

```text
AGENTS.md 및 프로젝트 문서를 확인하고 M0~M5 상태와 결과를 감사하라. M6(R4)만 수행하라.

모든 실험의 run manifest, raw 지표, 요약표·그래프, 실제 config와 코드 해시를 대조하고 안정성 기준, 측정 구간, 반복, 변수 통제, 정확성, 누락과 비교 가능성을 점검하라. 발견한 분석 오류를 수정하고 관련 테스트·그래프 재생성 및 필요한 대표 run을 합의한 예산 내 재검증하라.

깨끗한 환경에서 최소 smoke와 원본 데이터 기반 결과 재생성을 검증하라. 블로그에서 활용할 실험별 결과표, 고해상도 차트/캡션, 환경/재현 명령, 주장별 run ID/근거 경로, 실험 한계와 목표 부하 기반 P 결정 가이드를 정리하라. 관측 사실·해석·미검증 가설을 구분하고 임의 수치나 보편적 최적 P를 제시하지 마라. 블로그 완성 원고 대신 근거 패키지를 작성하라.

최종 docs/STATUS.md에 전체 완료/부분 완료/차단 항목과 실행 검증 결과, 결과물 경로, 남은 위험을 기록하고 사용자에게 최종 인계하라.
```

## Gate 실패 시 — 해당 단계 복구 요청 (필요할 때만)

```text
AGENTS.md 및 현재 docs/STATUS.md와 해당 마일스톤의 요구사항을 확인하라. 현재 단계가 PARTIAL 또는 BLOCKED인 원인을 실제 코드·로그·raw 결과를 통해 재현하고, 승인된 범위 안에서 수정한 뒤 영향을 받는 테스트 및 실험을 재검증하라. 기존 결과는 덮어쓰지 말고 수정 전후의 비교 가능성을 표시하라. 미실행을 PASS 처리하지 말며 해결되지 않은 제한 및 필요한 사용자 결정을 기록하라. 현재 gate의 재판정으로 종료하고 다음 단계로 넘어가지 마라.
```

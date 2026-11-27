# Flink Parallelism 벤치마크

로컬 WSL2/Docker Desktop에서 Flink의 지속 처리량, CPU·operator 병렬성, Hot Key, 분산 집계를 비교하는 프로젝트다. 단계별 실행 상태와 실제 증거는 [STATUS.md](docs/STATUS.md)에 있다. [DESIGN.md](docs/DESIGN.md)는 자원·워크로드·비교 조건을, [METRICS.md](docs/METRICS.md)는 지표와 산식을 설명한다.

네 실험의 통합 결과표, 블로그용 SVG와 캡션, run ID, 분석 재생성 명령과 목표 부하 기반 P 선택 절차는 [M6 근거 패키지](docs/M6-EVIDENCE.md)에 있다.

## M1 재현

WSL2의 프로젝트 ext4에서 실행한다. runner가 Docker socket에 접근하고 Windows 가용 메모리와 VHD backing drive를 조회한다. 기존 컨테이너를 유지하면서 고유 Compose 프로젝트, topic, group 및 checkpoint 경로를 생성하고 종료 시 해당 임시 자원을 회수한다.

```bash
bash scripts/build.sh
python3 -m unittest discover -s tests -v

python3 scripts/run.py --phase smoke --scenario finite-p8 \
  --cpu 2 --source-p 8 --keyed-p 8 --sink-p 8 --rate 120 \
  --warm 15 --measure 45 --tail 5 --keys 32 --hot 800000 \
  --rounds 65536 --latency-sample 16

python3 scripts/analyze.py runs/smoke/<run_id>
```

빌드 이미지와 런타임 이미지의 고정 digest는 설계의 버전 잠금 표를 따른다. Docker 로컬 캐시에 이미지가 없으면 그 digest로 pull한다. runner stdout에 run ID가 표시된다. 해당 디렉터리의 `manifest.json`과 `raw/`는 원본 증거이며 재생성 명령이 해시를 확인한다. `derived/`의 JSON, CSV, SVG는 원본에서 재생성한다. `runs/`는 로컬 증거 디렉터리이며 Git에서 제외한다.

이 작업공간의 M1 발행 예산은 사용을 마쳤다. 위 smoke를 다시 실행할 때는 별도 실행 예산과 새 작업공간을 사용한다. 기존 원본은 이곳에서 다시 분석할 수 있다.

[pilot 실행 조건](docs/M1-PROTOCOL.md)과 [단계별 완료 기준](docs/MILESTONES.md)을 참조한다. 다음 단계는 선행 gate 확인 뒤 [PROMPTS.md](PROMPTS.md)의 해당 단계 요청으로 시작한다.

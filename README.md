# Real-time Multi-Agent Telemetry Pipeline

> UDP로 들어오는 다개체(multi-agent) 위치 스트림을 **동시성 있게 처리**하고, **WebSocket 3D 뷰어**로 보여주며, **MySQL에 배치로 영속화**하는 파이프라인.
> 설계 결정마다 **직접 벤치마크로 검증**했고, C++로 mutex 큐와 lock-free SPSC 큐를 비교했다.

*(프로젝트 이름은 가칭)* · 데이터: [Metrica Sports 공개 샘플](https://github.com/metrica-sports/sample-data) (축구 트래킹 데이터를 "가상 센서"로 재생)

**목차** · [1. 개요](#1-개요) · [2. 핵심 결과](#2-핵심-결과-한눈에) · [3. 아키텍처](#3-아키텍처) · [4. 설계 결정](#4-설계-결정과-이유) · [5. 벤치마크](#5-벤치마크) · [6. 문제와 교훈](#6-겪은-문제와-교훈) · [7. 실행 방법](#7-실행-방법) · [8. 저장소 구조](#8-저장소-구조) · [9. 한계와 로드맵](#9-한계와-로드맵)

---

## 1. 개요

축구 선수 트래킹 데이터는 소재일 뿐이고, 이 프로젝트가 보여주려는 능력은 다음 흐름 전체다.

**실시간 수집 → 네트워크 전송 → 동시성 처리 → 버퍼링/백프레셔 → 영속화 → 시각화**

- **데이터**: Home/Away 두 팀, 팀당 선수 14명 + 공, 25Hz, 145,006 프레임(약 96분). 좌표는 0~1로 정규화.
- **부하**: 팀별 25패킷/초 × 2팀 = **50패킷/초**. 패킷 하나 = 한 팀의 한 프레임.
- **뷰어**: Three.js 3D 뷰어. 데이터가 끊기면 선수가 Fresh → Delayed → Stale 색으로 바뀐다.

<!-- TODO: 데모 GIF/영상 링크 -->

---

## 2. 핵심 결과 (한눈에)

> 측정 환경: GitHub Codespace, AMD EPYC 7763, 2 vCPU(= 물리 코어 1개의 하이퍼스레드 2개), MySQL 8.0. 절대값은 이 환경 한정이고, 상대 비교와 측정 방법이 핵심이다. 자세한 해석과 한계는 [5. 벤치마크](#5-벤치마크).

| 주제 | 결과 |
|---|---|
| **패킷 포맷** | JSON 약 688B → 고정 크기 바이너리 **136B** (약 **1/5**). 바이트율 34,400 → 6,800 B/s. NaN도 그대로 표현 |
| **큐: mutex vs lock-free SPSC** | 패킷당 CPU **약 4.5~9배** 절감, 최대 처리량 **약 6~10배**, 100만 pps 고정 부하의 중앙값 지연 **약 10배** 낮음 (0.08~0.09 µs vs 0.91~0.95 µs) |
| **memory_order / 인덱스 캐싱** | `seq_cst`는 acq/rel 대비 처리량 약 30% 낮음. 상대 인덱스 캐싱은 약 40% 높음 (편차 커서 방향성 위주) |
| **DB batch 크기** | 엄격 모드에서 batch 1 → 1,000: **356 → 25,249 rows/s (약 70배)**. commit당 고정 비용 약 2ms를 batch로 나눠 갚는 구조 |
| **DB 쓰기 격리 (async writer)** | DB flush 300ms 지연을 주입하면 동기 방식은 수신 처리가 **약 302ms** 멈추고, 비동기 writer는 수신 처리 **p99 0.1~0.4ms** 유지. 실제 flush 스파이크(최대 172ms)도 수신 경로에 영향 없음 |
| **정합성** | 약 30분 연속 수신에서 stale **0**. DB 저장 검증(약 104초, 5,212행)에서 sequence 구멍 **0**. 큐 벤치마크의 모든 실행에서 순서 뒤집힘 0, (받은 수 + 버린 수) = 보낸 수 |

---

## 3. 아키텍처

### 라이브 파이프라인

```mermaid
flowchart LR
    R["replay_server.py<br/>Home / Away, 25Hz"] -- "UDP :9999<br/>JSON (또는 136B 바이너리)" --> U

    subgraph AGG["aggregator_db.py"]
        U["UDP 수신 스레드<br/>sequence 검증 · stale 폐기"]
        U -- "latest_frames + lock" --> B["broadcaster<br/>(asyncio)"]
        U -- "row" --> Q[("bounded queue")]
        Q --> W["writer 스레드<br/>batch flush"]
    end

    B -- "WebSocket :8765" --> V["Three.js 뷰어"]
    W -- "INSERT batch + COMMIT" --> D[("MySQL<br/>frames")]
```

### C++ 큐 벤치마크 (파이프라인과 분리된 실험 장치)

```mermaid
flowchart LR
    P["producer 스레드 (core 0)<br/>TelemetryPacket 생성"] -- "try_push" --> Q{{"큐 (용량 4096)<br/>mutex 2종 · SPSC 4종"}}
    Q -- "try_pop" --> C["consumer 스레드 (core 1)<br/>순서 검사 · 지연 측정"]
```

UDP/WebSocket 없이 큐만 떼어서 비교한다. 소켓·커널 비용이 섞이면 큐 차이가 가려지기 때문이다.

### 컴포넌트

| 컴포넌트 | 역할 |
|---|---|
| `replay_server.py` | CSV를 25Hz로 재생하는 가상 센서. 팀별 sequence 부여. `--binary`로 136B 패킷 전송 |
| `aggregator_db.py` | UDP 수신(스레드) → sequence 검증/stale 폐기 → WebSocket broadcast + MySQL 배치 저장 |
| `viewer.html` | Three.js 3D 뷰어. 팀별 색, 선수 번호 라벨, Fresh/Delayed/Stale 표시 |
| `queue_bench.cpp` | mutex 큐 2종 + lock-free SPSC 4종(메모리 오더/인덱스 캐싱/캐시 라인 분리 변형) 벤치마크 |
| `db_bench.py` | batch 크기 × 내구성 설정별 INSERT 처리량·지연 측정 |

### 바이너리 패킷 (`TelemetryPacket`, 136B, padding 없음)

`struct.pack("<QIBBH30f")` ↔ C++ struct, `static_assert(sizeof == 136)`로 검증.

| 필드 | 타입 | 바이트 |
|---|---|---|
| timestamp_ns | uint64 | 8 |
| sequence | uint32 | 4 |
| team (0=Home, 1=Away) | uint8 | 1 |
| num_players | uint8 | 1 |
| reserved | uint16 | 2 |
| players[14][2] (x, y) | float | 112 |
| ball (x, y) | float | 8 |

멤버가 같아도 순서에 따라 크기가 달라진다(실험: 24B vs 16B). 큰 멤버부터 배치해서 padding을 없앴다.

### DB 스키마

```sql
CREATE TABLE frames (
  session_id INT UNSIGNED NOT NULL,
  team       TINYINT UNSIGNED NOT NULL,   -- 0=Home, 1=Away
  sequence   INT UNSIGNED NOT NULL,
  recv_ns    BIGINT UNSIGNED NOT NULL,
  payload    VARBINARY(2048) NOT NULL,    -- 받은 JSON 원문 그대로
  PRIMARY KEY (session_id, team, sequence)
) ENGINE=InnoDB;
```

---

## 4. 설계 결정과 이유

| 결정 | 이유 |
|---|---|
| **UDP** (replay → aggregator) | 최신 상태가 중요해서 재전송보다 속도 우선. 신뢰성은 sequence로 직접 검증 |
| **WebSocket** (aggregator → 브라우저) | 브라우저가 raw socket을 열 수 없어서 강제됨 (TCP라 순서가 보장되는 건 부수 효과) |
| **sequence를 자체 생성** | CSV의 Frame 컬럼과 분리해서 데이터 소스에 의존하지 않는 검증 체계를 만들기 위해 |
| **stale 필터는 aggregator에서** | 문제가 생기는 지점(UDP)에 가깝고, 클라이언트가 늘어도 로직이 한 곳에만 있으면 됨 |
| **뷰어 쪽 백프레셔 = 최신 프레임만 유지** | 큐에 쌓지 않고 `latest_frames`를 덮어씀. 수신/전송 스레드를 분리하고 lock은 스냅샷 복사 순간에만 |
| **새 sequence일 때만 전송** | 송신이 끊기면 WebSocket도 조용해져서 뷰어가 stale 상태를 표시할 수 있음 |
| **바이너리 136B 패킷** | JSON 파싱 비용 제거, NaN을 그대로 표현, 크기 약 1/5, padding 없는 레이아웃 |
| **C++ 벤치마크는 큐만 분리** | UDP/커널 노이즈를 배제해야 큐 차이가 보임. Python은 GIL 때문에 mutex vs lock-free 비교가 무의미 |
| **DB 쓰기는 async writer + bounded queue** | 수신 경로를 DB 상태와 분리. 큐가 가득 차면 새 row를 버리고 개수를 셈 (실시간 시스템에서 수신을 막지 않는 정책) |
| **flush는 "크기 또는 시간 중 먼저"** | 현재 부하(50행/초)에서는 시간 기준(200ms)이, 부하가 커지면 크기 기준(100행)이 작동 |
| **payload에 받은 JSON 원문 저장** | 나중에 replay 때 뷰어가 쓰는 형식 그대로 다시 보낼 수 있음 |

---

## 5. 벤치마크

모든 측정은 **Codespace 2 vCPU(물리 코어 1개의 하이퍼스레드 2개)** 에서 했다. 같은 코어의 하이퍼스레드는 L1 캐시를 공유하므로 코어 간 캐시 라인 전송 비용이 실제 서버보다 작을 수 있다.

### 5.1 큐: mutex vs lock-free SPSC

producer/consumer 스레드를 코어 0/1에 고정하고, 136B 패킷을 용량 4096의 큐로 흘려보낸다. 가득 차면 새 패킷을 버린다(실시간 정책). 지연은 16개 중 1개만 측정한다(패킷마다 시계를 읽는 비용이 처리량 상한이 되는 걸 막기 위해). 5회 중앙값.

**① 최대 속도 (200만 패킷)**

| 큐 | 처리량 Mpkt/s (최소~최대) | CPU ns/pkt |
|---|---|---|
| `std::queue` + mutex | 2.18 (1.15~3.33) | 590 |
| 링버퍼 + mutex | 2.55 (2.34~5.86) | 374 |
| SPSC acq/rel, head/tail 같은 캐시 라인 | 14.55 (9.63~19.14) | 83 |
| SPSC acq/rel, head/tail 분리(`alignas(64)`) | 14.72 (8.79~19.75) | 84 |
| SPSC `seq_cst`, 분리 | 10.22 (1.54~15.51) | 113 |
| SPSC acq/rel, 분리 + 인덱스 캐싱 | 20.94 (6.89~25.48) | 67 |

**② 고정 속도 100만 pps — 중앙값(p50) 지연**

| 큐 | p50 지연 |
|---|---|
| `std::queue` + mutex / 링버퍼 + mutex | 0.95 µs / 0.91 µs |
| SPSC (4가지 변형) | 0.08~0.09 µs |

**해석**
- **확실**: 패킷당 CPU 약 4.5~9배, 처리량 약 6~10배, 중앙값 지연 약 10배. 두 번의 측정(Step 4/5)에서 방향이 재현됨.
- **방향은 일관, 크기는 잠정**: `seq_cst`는 처리량 −30% / CPU +35%. 인덱스 캐싱은 처리량 +42% / CPU −20% (실행 간 범위가 넓음).
- **차이 없음**: head/tail 캐시 라인 분리. 같은 물리 코어의 하이퍼스레드라 L1을 공유해서 false sharing이 안 나타난 것으로 보임(가설).
- **해석하지 않음**: ①의 지연/드롭(큐가 포화된 상태라 큐 비교 지표가 아님. 포화 시 지연 ≈ 큐 용량 ÷ 처리량), ②의 p99 이후 꼬리 지연(모든 큐에서 약 1.5~5ms로 비슷함 → 큐가 아니라 공유 vCPU의 스케줄링 노이즈).
- SPSC의 최대 속도 한 번의 실행은 약 25ms뿐이라 ms 단위 스케줄링 흔들림이 범위를 넓힌다.

> 이 수치는 **큐 자체**의 성능이다. 실제 파이프라인 전체가 6~10배 빨라진다는 뜻이 아니다 (UDP 수신, 직렬화, WebSocket 전송 비용이 따로 있고, 현재 부하 50 pkt/s에서는 어느 큐를 써도 차이가 안 난다).

### 5.2 DB: batch 크기 × 내구성 설정

단일 연결, 136B payload, 20,000행, 3회 중앙값. 엄격 = `innodb_flush_log_at_trx_commit=1, sync_binlog=1` / 느슨 = `=2, sync_binlog=0` (OS 크래시 시 최근 약 1초 유실 가능).

| batch | 엄격 rows/s | 느슨 rows/s | 엄격 flush p50 |
|---|---|---|---|
| 1 | 356 | 1,948 | 2.35 ms |
| 10 | 2,966 | 12,800 | 2.89 ms |
| 100 | 14,197 | 25,775 | 5.27 ms |
| 1,000 | 25,249 | 33,813 | 27.0 ms |
| 10,000 | 27,509 | 32,656 | 222.9 ms |

- commit당 고정 비용 약 2ms(fsync). batch는 이 고정비를 나눠 갚는 장치.
- batch 1,000 근처에서 포화 → 이후는 행당 비용(약 30~36µs)이 상한. 지연만 커짐.
- **현재 부하(50행/초)에서는 DB가 병목이 아니다** (엄격 모드 batch=1로도 7배 여유). 정규화(선수 단위 행)하거나 에이전트를 늘리면 batch가 필수.
- 한계: 단일 연결(group commit 미측정), 로컬 디스크(fsync 비용은 디스크에 따라 크게 다름).

### 5.3 수신 경로와 DB 분리: sync vs async

DB flush 전에 300ms 지연을 주입해서 느린 DB를 흉내 냈다. (5초 구간 통계)

| 방식 | 수신 처리시간 p99 | 비고 |
|---|---|---|
| async (지연 없음) | 0.1~0.4 ms | flush avg 1.3~3.3 ms |
| **sync** + 300ms 지연 | **약 302 ms** | 5초 중 약 3초 수신 스레드가 정지 |
| async + 300ms 지연 | 0.1~0.16 ms | DB 소화 속도 ≈ batch ÷ flush = 약 333행/초 > 도착 50행/초라 드롭 없음 |

- 지연 없는 async 실행 중 **실제 flush 스파이크 172.6ms**가 발생했지만 같은 구간의 수신 처리시간 max는 0.263ms였다.
- sync에서도 유실이 없었던 건 커널 UDP 소켓 버퍼가 정지 시간 동안의 약 15패킷을 받아줬기 때문. 유실은 "정지 시간 × 패킷 수"가 버퍼를 넘을 때부터 발생한다.
- 지표 한계: 처리시간은 `recvfrom` 이후만 재서 소켓 버퍼에서 기다린 시간이 안 보인다 → sync의 실제 지연은 더 크다.
- 드롭 조건: `batch 크기 ÷ flush 시간 < 도착 속도`이고 큐가 가득 찼을 때.

**저장 검증과 포화 실측** (실제 MySQL, `SELECT ... GROUP BY team`으로 sequence 구멍 확인)

| 실행 | 도착 | 저장 | 드롭 | sequence 구멍 |
|---|---|---|---|---|
| 정상 (`async`, 기본 설정, 약 104초) | 5,212행 | 5,212행 (100%) | 0 | **0** (Home 0, Away 0) |
| 포화 (`async`, 300ms 지연, `--batch-size 10 --flush-ms 100 --queue-size 20`, 약 84초) | 4,182행 | 2,778행 (66.4%) | 1,404행 (33.6%) | Home 701, Away 703 |

- 포화 실행의 저장 비율은 이론값과 일치한다: DB 소화 속도 ≈ batch 10 ÷ flush 약 0.30초 = 약 33행/초, 도착 50행/초 → 약 66%.
- 드롭은 Home/Away가 비슷하게 일어났다(큐를 두 팀이 공유). 버려진 row는 DB에서 sequence 구멍으로 드러나므로 replay 시 어디가 비었는지 알 수 있다.

---

## 6. 겪은 문제와 교훈

| 증상 | 원인 | 교훈 |
|---|---|---|
| 브라우저에서 JSON 파싱 에러 | 공 좌표가 NaN → NaN은 유효한 JSON이 아님 | `None`/`null`로 변환. 바이너리는 NaN을 그대로 표현 가능 |
| 유실 의심이 이중으로 로깅됨 | `max()`로 마지막 sequence를 추적 | `seq <= last`면 즉시 stale 처리하고 종료하는 구조로 단순화 |
| 좌표는 항상 처음부터 나오는데 sequence만 맞음 | `start_idx`로 자른 `df_to_send`를 만들고 원본 `df`를 순회 | **관측 가능성**: Sequence와 Frame을 화면에 같이 띄워둔 덕에 발견 |
| 송신을 멈춰도 stale 색상이 안 나옴 | 새 데이터가 없어도 마지막 프레임을 계속 재전송 | 이전에 보낸 sequence와 다를 때만 전송 |
| 선수 상태가 항상 "방금 갱신됨" | 타임스탬프를 렌더 루프에서 갱신 | 진짜 데이터가 도착한 `ws.onmessage`에서만 갱신 |
| `counter += 1`이 멀티스레드에서도 정확함 | Python GIL이 보호 | `sleep`으로 read-modify-write 사이를 벌려야 race condition 재현. 그래서 동시성 벤치마크는 C++로 |
| 큐 벤치마크 처리량이 상한에 막힘 | 패킷마다 시계를 읽는 비용(약 25ns) | **측정 자체가 비용**: 1/16 표본 측정으로 교체 |
| 최대 속도 모드의 지연이 수 ms | 포화 상태의 지연 = 큐 용량 ÷ 처리량 | 부하 조건에 맞는 지표만 해석 |
| p99 이후 지연이 모든 큐에서 비슷 | 공유 vCPU의 스케줄링 노이즈 | 환경 노이즈와 큐 성능을 구분해서 보고 |

<details>
<summary>그 외 (클릭해서 펼치기)</summary>

- **파일명 충돌**: `pandas.py`로 저장하면 `import pandas`가 자기 자신을 참조(circular import).
- **`let` TDZ**: 선언보다 먼저 실행되는 코드에서 `let` 변수를 참조하면 에러.
- **Three.js `.copy()` vs `.set()`**: 숫자 색상값에 `.copy()`(Color 전용)를 쓰면 조용히 실패해서 검정색으로 보임.
- **Codespace 포트 Private/Public**: WebSocket handshake가 302로 리다이렉트되는 건 포트가 Private이라 인증이 끼어들어서.
- **`struct.pack`의 `B`는 정수만**: 팀 이름 문자열을 넘기면 `required argument is not an integer`.
- **이전 실험 프로세스가 같은 포트로 계속 송신**: 바이너리 테스트에 JSON 패킷(680~700B)이 섞임 → 새 실험 전에 `pkill -f replay_server.py`.
- **통계 출력이 패킷 도착 시에만 갱신**: 송신이 멈추면 출력도 멈춤. 타이머 스레드 필요(fault injection 단계).
- **MySQL 8 기본 설정**: binlog가 기본으로 켜져 있어 commit당 fsync가 2번. 내구성 비교 시 `sync_binlog`도 같이 봐야 함. pymysql은 `cryptography`가 필요.
- **락을 빼면 사라지는 게 아니라 숨는다**: `call_soon_threadsafe`도 내부적으로 동기화를 함.

</details>

---

## 7. 실행 방법

**준비**: Python 3, `pip install pandas websockets pymysql cryptography`, C++17 컴파일러, MySQL 8, 데이터 CSV(Metrica 샘플).

```bash
# MySQL (최초 1회)
sudo apt-get install -y mysql-server && sudo service mysql start
sudo mysql -e "CREATE DATABASE IF NOT EXISTS telemetry;
  CREATE USER IF NOT EXISTS 'tele'@'localhost' IDENTIFIED BY 'tele_pw';
  GRANT ALL ON telemetry.* TO 'tele'@'localhost'; FLUSH PRIVILEGES;"
```

**라이브 파이프라인**
```bash
python week11/aggregator_db.py --db-mode async      # off | sync | async
cd week2 && python run_all.py                       # Home/Away 동시 송신 (JSON). 인자: [start_idx]
# week4/viewer.html을 Live Server(포트 5500)로 열기
```

**벤치마크**
```bash
# 큐 (C++)
cd week9~10
g++ -std=c++17 -O2 -Wall -Wextra -pthread -o queue_bench queue_bench.cpp
./queue_bench 2000000 0          # 최대 속도
./queue_bench 2000000 1000000    # 100만 pps 고정
cd ..

# DB batch (엄격/느슨은 아래 설정을 바꿔서 두 번)
sudo mysql -e "SET GLOBAL innodb_flush_log_at_trx_commit=1; SET GLOBAL sync_binlog=1"
python week11/db_bench.py

# 느린 DB 흉내 (sync vs async 비교)
python week11/aggregator_db.py --db-mode sync  --db-delay-ms 300
python week11/aggregator_db.py --db-mode async --db-delay-ms 300 --queue-size 20 --batch-size 10 --flush-ms 100
```

바이너리 송신은 `python replay_server.py Home <csv> 0 --binary` (또는 `run_all.py 0 --binary`). 이 경우 JSON을 기대하는 aggregator/뷰어는 쓸 수 없고, C++ 수신기(`mutex_queue_v2`)로 받는다.

---

## 8. 저장소 구조

학습 과정(주차별)이 그대로 폴더 구조다. 최종 결과물은 `week2`(송신기) · `week4`(뷰어) · `week9~10`(C++) · `week11`(DB)에 있다.

```
project1-8-30-/
├── week1/     receiver.py, sender.py                          # UDP 소켓 기초
├── week2/     load_csv.py, replay_server.py, run_all.py       # 가상 센서: CSV 재생 → UDP (JSON / --binary)
│              Sample_Game_1_RawTrackingData_{Home,Away}_Team.csv   # 데이터 (저장소 미포함, 아래 참고)
├── week3/     aggregator.py, websocket_server.py, test.html   # asyncio aggregator (UDP → WebSocket)
├── week4/     viewer.html                                     # Three.js 3D 뷰어 (week5~8에 걸쳐 기능 추가)
├── week5/     chaos_sender.py                                 # 유실/순서 뒤집힘 실험용 송신기
├── week7/     aggregator_threaded.py, race_test.py            # threading + lock 구조, race condition 재현
├── week8/                                                     # Home/Away 동시 스트리밍 (코드는 week2·4·7에 반영)
├── week9~10/  packet.h, packet_check.cpp, udp_receiver.cpp,
│              mutex_queue.cpp, mutex_queue_v2.cpp, queue_bench.cpp   # C++ 포팅, 큐 벤치마크
└── week11/    aggregator_db.py, db_bench.py                   # MySQL batch writer, DB 벤치마크
```

<!-- TODO: week5/chaos_sender.py 설명 확인, week2의 *_w9.py 파일 정리 여부 결정 -->

데이터 CSV는 용량이 커서 저장소에 포함하지 않고 Metrica 샘플 링크에서 받아 `week2/`에 둔다. 컴파일된 실행 파일과 `__pycache__`도 `.gitignore`로 제외한다.

---

## 9. 한계와 로드맵

**현재 한계**
- C++ 경로는 벤치마크 전용이다. 뷰어는 아직 Python aggregator(JSON)에 붙어 있다.
- 측정 환경이 SMT 1코어라 false sharing·코어 간 캐시 비용이 실제 서버와 다를 수 있다. 같은 바이너리를 다른 환경에서 다시 돌려 비교할 수 있다.
- 부하는 초당 50패킷이다. 스케일 테스트(수천 에이전트)는 하지 않았다.
- DB는 같은 서버의 로컬 MySQL, 단일 writer 연결이고 정규화(선수 단위 행)와 조회 성능은 측정하지 않았다.
- 유실/순서 뒤집힘 같은 장애 상황은 아직 재현하지 않았다 (실제 인터넷에서도 50pps에서는 거의 생기지 않는다).

**로드맵**
- [x] UDP 수신 · sequence 검증 · stale 처리 · 3D 뷰어 (W1~6)
- [x] threading + lock 구조, Home/Away 동시 스트리밍 (W7~8)
- [x] C++ 포팅 · 바이너리 패킷 · 큐 벤치마크 (W9~10)
- [x] MySQL batch writer · DB 벤치마크 (W11)
- [ ] README 정리 (이 문서) · 아키텍처 그림 · 데모 영상
- [ ] REST API (FastAPI): 세션 목록, 프레임 범위 조회
- [ ] Replay: 저장된 프레임을 원래 속도로 WebSocket 송출 → 기존 뷰어로 재생
- [ ] Fault injection: `--packet-loss`, `--jitter`로 유실/순서 뒤집힘 재현
- [ ] Docker Compose로 재현 가능한 실행 환경

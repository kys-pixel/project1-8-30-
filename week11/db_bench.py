"""Week 11 - Step 1: MySQL INSERT 벤치마크 (batch size x 내구성 설정)

목적: DB 쓰기 비용만 따로 떼어서, 한 번에 몇 행씩 묶어서(commit) 넣을 때
      처리량(rows/s)과 commit 지연이 어떻게 달라지는지 측정한다.
      (큐 벤치마크에서 큐만 떼어서 비교한 것과 같은 방식)

준비:
  pip install pymysql cryptography
  (MySQL 설치/계정 생성은 안내 메시지 참고)

실행:
  python db_bench.py
  python db_bench.py --rows 50000 --batches 1,100,1000 --repeat 3

내구성 설정을 바꿔가며 두 번 돌려서 비교한다:
  sudo mysql -e "SET GLOBAL innodb_flush_log_at_trx_commit=1; SET GLOBAL sync_binlog=1"   # 엄격 (기본값)
  sudo mysql -e "SET GLOBAL innodb_flush_log_at_trx_commit=2; SET GLOBAL sync_binlog=0"   # 느슨 (OS 크래시 시 최근 약 1초 유실 가능)
"""

import argparse
import statistics
import time

import pymysql

PAYLOAD = bytes(range(136))  # TelemetryPacket 136B 크기의 더미 payload

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS frames_bench (
  session_id INT UNSIGNED NOT NULL,
  team       TINYINT UNSIGNED NOT NULL,
  sequence   INT UNSIGNED NOT NULL,
  sent_ns    BIGINT UNSIGNED NOT NULL,
  payload    VARBINARY(256) NOT NULL,
  PRIMARY KEY (session_id, team, sequence)
) ENGINE=InnoDB
"""

INSERT_SQL = (
    "INSERT INTO frames_bench (session_id, team, sequence, sent_ns, payload) "
    "VALUES (%s, %s, %s, %s, %s)"
)


def connect(a):
    return pymysql.connect(
        host=a.host, port=a.port, user=a.user, password=a.password,
        database=a.db, autocommit=False,
    )


def scalar(cur, expr):
    try:
        cur.execute(f"SELECT {expr}")
        return cur.fetchone()[0]
    except pymysql.MySQLError:
        return "n/a"


def pct(sorted_vals, f):
    return sorted_vals[int(f * (len(sorted_vals) - 1))]


def run_config(conn, batch, rows, max_seconds):
    """batch행씩 묶어서 INSERT + COMMIT을 반복. rows를 다 넣거나 max_seconds가 지나면 종료."""
    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE frames_bench")
    conn.commit()

    flush_ms = []  # 배치 1회(INSERT + COMMIT)에 걸린 시간
    done = 0
    t0 = time.perf_counter()
    while done < rows and time.perf_counter() - t0 < max_seconds:
        n = min(batch, rows - done)
        data = [
            (1, (done + k) & 1, (done + k) >> 1, time.time_ns(), PAYLOAD)
            for k in range(n)
        ]
        t1 = time.perf_counter()
        cur.executemany(INSERT_SQL, data)
        conn.commit()
        flush_ms.append((time.perf_counter() - t1) * 1000)
        done += n
    elapsed = time.perf_counter() - t0

    cur.execute("SELECT COUNT(*) FROM frames_bench")
    stored = cur.fetchone()[0]

    flush_ms.sort()
    return {
        "done": done,
        "rows_per_s": done / elapsed if elapsed > 0 else 0.0,
        "p50_ms": pct(flush_ms, 0.50),
        "p99_ms": pct(flush_ms, 0.99),
        "max_ms": flush_ms[-1],
        "ok": stored == done,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=3306)
    ap.add_argument("--user", default="tele")
    ap.add_argument("--password", default="tele_pw")
    ap.add_argument("--db", default="telemetry")
    ap.add_argument("--rows", type=int, default=20000, help="설정당 넣을 행 수")
    ap.add_argument("--batches", default="1,10,100,1000,10000", help="쉼표로 구분한 batch size 목록")
    ap.add_argument("--max-seconds", type=float, default=15.0, help="설정당 시간 상한 (batch=1이 느릴 때 대비)")
    ap.add_argument("--repeat", type=int, default=3, help="설정당 반복 횟수 (중앙값 사용)")
    a = ap.parse_args()

    batches = [int(x) for x in a.batches.split(",")]
    conn = connect(a)
    cur = conn.cursor()
    cur.execute(CREATE_SQL)
    conn.commit()

    print(
        f"server={scalar(cur, '@@version')}, "
        f"innodb_flush_log_at_trx_commit={scalar(cur, '@@innodb_flush_log_at_trx_commit')}, "
        f"sync_binlog={scalar(cur, '@@sync_binlog')}, "
        f"log_bin={scalar(cur, '@@log_bin')}, "
        f"rows={a.rows}, max_seconds={a.max_seconds}, repeat={a.repeat}, payload=136B"
    )

    run_config(conn, 100, 2000, 5.0)  # 워밍업 (결과 버림)

    results = {b: [] for b in batches}
    for r in range(a.repeat):
        for b in batches:  # 설정을 번갈아 실행해서 환경 변화가 한쪽에 몰리지 않게 함
            results[b].append(run_config(conn, b, a.rows, a.max_seconds))
        print(f"repeat {r + 1}/{a.repeat} done", flush=True)

    print(f"\n(각 값은 {a.repeat}회 실행의 중앙값, rows/s 옆 괄호는 최소~최대)\n")
    print("| batch size | rows done | rows/s | flush p50 (ms) | flush p99 (ms) | flush max (ms) | check |")
    print("|---|---|---|---|---|---|---|")
    for b in batches:
        rs = results[b]
        rps = [x["rows_per_s"] for x in rs]
        print(
            f"| {b} | {int(statistics.median([x['done'] for x in rs]))} "
            f"| {statistics.median(rps):.0f} ({min(rps):.0f}~{max(rps):.0f}) "
            f"| {statistics.median([x['p50_ms'] for x in rs]):.2f} "
            f"| {statistics.median([x['p99_ms'] for x in rs]):.2f} "
            f"| {statistics.median([x['max_ms'] for x in rs]):.2f} "
            f"| {'OK' if all(x['ok'] for x in rs) else 'FAIL'} |"
        )

    cur.execute("TRUNCATE TABLE frames_bench")
    conn.commit()
    conn.close()


if __name__ == "__main__":
    main()
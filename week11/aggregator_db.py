"""Week 11 - Step 2: aggregator + batch writer (MySQL 영속화)

구조:
  [UDP 수신 스레드] --(검증 통과한 프레임)--> viewer로 broadcast (기존과 동일)
                    +--(row)--> DB 쓰기 (모드에 따라 다름)

DB 모드 (--db-mode):
  off   : DB 안 씀 (기존 aggregator_threaded.py와 동일)
  sync  : 수신 스레드가 직접 batch를 모아 INSERT/COMMIT  -> DB가 느리면 수신이 같이 멈춤
  async : 별도 writer 스레드가 bounded queue에서 꺼내 INSERT/COMMIT
          -> DB가 느려도 수신은 안 멈춤. 큐가 가득 차면 새 row를 버리고 개수를 센다 (실시간 정책)

flush 조건: batch가 --batch-size에 도달하거나, 첫 row를 받은 뒤 --flush-ms가 지나면 (먼저 닿는 쪽)

실행 예:
  python aggregator_db.py --db-mode async
  python aggregator_db.py --db-mode sync --db-delay-ms 300     # 느린 DB 흉내 (수신 스레드가 멈추는 걸 확인)
  python aggregator_db.py --db-mode async --db-delay-ms 300 --queue-size 20   # 큐 포화 -> dropped 증가

준비:
  pip install pymysql cryptography   (이미 했다면 생략)
  DB/계정은 db_bench.py 때와 같음. frames 테이블은 자동 생성됨.
"""

import argparse
import asyncio
import json
import queue
import socket
import threading
import time

import websockets

TEAM_ID = {"Home": 0, "Away": 1}

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS frames (
  session_id INT UNSIGNED NOT NULL,
  team       TINYINT UNSIGNED NOT NULL,
  sequence   INT UNSIGNED NOT NULL,
  recv_ns    BIGINT UNSIGNED NOT NULL,
  payload    VARBINARY(2048) NOT NULL,
  PRIMARY KEY (session_id, team, sequence)
) ENGINE=InnoDB
"""

INSERT_SQL = (
    "INSERT INTO frames (session_id, team, sequence, recv_ns, payload) "
    "VALUES (%s, %s, %s, %s, %s)"
)

# ---- 공유 상태 (UDP 스레드가 쓰고, asyncio 스레드가 읽음) ----
latest_frames = {}   # {"Home": (seq, raw_message), "Away": (seq, raw_message)}
last_sequence = {}   # {"Home": n, "Away": n}
lock = threading.Lock()  # 위 두 변수를 함께 보호

connected_clients = set()  # asyncio 스레드만 접근 -> 락 불필요


class Metrics:
    """여러 스레드가 갱신하고 stats 스레드가 주기적으로 읽어가는 카운터."""

    def __init__(self):
        self.lock = threading.Lock()
        self.handle_ms = []   # 패킷 1개 처리 시간 (recvfrom 이후 ~ 처리 끝)
        self.flush_ms = []    # flush 1회에 걸린 시간
        self.written = 0
        self.dropped = 0      # 큐가 가득 차서 버린 row
        self.failed = 0       # DB 에러로 버린 row

    def record_handle(self, ms):
        with self.lock:
            self.handle_ms.append(ms)

    def record_flush(self, ms, n, ok):
        with self.lock:
            self.flush_ms.append(ms)
            if ok:
                self.written += n
            else:
                self.failed += n

    def record_drop(self, n):
        with self.lock:
            self.dropped += n

    def snapshot(self):
        with self.lock:
            s = (self.handle_ms, self.flush_ms, self.written, self.dropped, self.failed)
            self.handle_ms, self.flush_ms = [], []
            self.written = self.dropped = self.failed = 0
        return s


class DbWriter:
    def __init__(self, args, metrics):
        import pymysql  # DB를 쓸 때만 필요

        self.pymysql = pymysql
        self.args = args
        self.metrics = metrics
        self.mode = args.db_mode
        self.session_id = int(time.time())
        self.flush_s = args.flush_ms / 1000.0
        self.flush_lock = threading.Lock()  # conn은 한 번에 한 스레드만 사용
        self.conn = self._connect()

        # async 전용
        self.q = queue.Queue(maxsize=args.queue_size)
        self.stop = threading.Event()
        self.thread = None
        # sync 전용 (수신 스레드만 접근)
        self.sync_batch = []
        self.sync_deadline = 0.0

        if self.mode == "async":
            self.thread = threading.Thread(target=self._writer_loop, daemon=True)
            self.thread.start()

    def _connect(self):
        a = self.args
        conn = self.pymysql.connect(
            host=a.db_host, port=a.db_port, user=a.db_user, password=a.db_password,
            database=a.db_name, autocommit=False,
        )
        cur = conn.cursor()
        cur.execute(CREATE_SQL)
        conn.commit()
        return conn

    def flush(self, rows):
        """rows를 INSERT + COMMIT. 호출한 스레드에서 실행됨 (sync면 수신 스레드, async면 writer 스레드)."""
        t0 = time.perf_counter()
        ok = True
        with self.flush_lock:
            try:
                if self.args.db_delay_ms > 0:
                    time.sleep(self.args.db_delay_ms / 1000.0)  # 느린 DB 흉내
                cur = self.conn.cursor()
                cur.executemany(INSERT_SQL, rows)
                self.conn.commit()
            except self.pymysql.MySQLError as e:
                ok = False
                print(f"❌ DB flush 실패 ({len(rows)}행 버림): {e}")
                try:
                    self.conn.rollback()
                except self.pymysql.MySQLError:
                    pass
                try:
                    self.conn = self._connect()
                except self.pymysql.MySQLError as e2:
                    print(f"❌ DB 재연결 실패: {e2}")
        self.metrics.record_flush((time.perf_counter() - t0) * 1000, len(rows), ok)

    def submit(self, row):
        if self.mode == "async":
            try:
                self.q.put_nowait(row)
            except queue.Full:
                self.metrics.record_drop(1)  # 수신 경로는 절대 막지 않음
        else:
            if not self.sync_batch:
                self.sync_deadline = time.monotonic() + self.flush_s
            self.sync_batch.append(row)
            # 주의: sync 모드의 시간 기준 flush는 패킷이 올 때만 검사됨
            if len(self.sync_batch) >= self.args.batch_size or time.monotonic() >= self.sync_deadline:
                batch, self.sync_batch = self.sync_batch, []
                self.flush(batch)

    def _writer_loop(self):
        batch, deadline = [], 0.0
        while True:
            try:
                row = self.q.get(timeout=0.1)
                if not batch:
                    deadline = time.monotonic() + self.flush_s
                batch.append(row)
            except queue.Empty:
                if self.stop.is_set() and not batch:
                    break
            if batch and (
                len(batch) >= self.args.batch_size
                or time.monotonic() >= deadline
                or self.stop.is_set()
            ):
                self.flush(batch)
                batch = []

    def close(self):
        """종료 시 남은 row를 마저 쓴다."""
        if self.mode == "async":
            self.stop.set()
            self.thread.join(timeout=10)
        elif self.sync_batch:
            self.flush(self.sync_batch)
            self.sync_batch = []


def udp_receiver(db, metrics):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 9999))

    while True:
        data, addr = sock.recvfrom(4096)
        t0 = time.perf_counter()
        recv_ns = time.time_ns()
        message = data.decode()
        frame = json.loads(message)
        team = frame["team"]
        seq = frame["sequence"]

        with lock:
            last = last_sequence.get(team, -1)

            if seq <= last:
                print(f"🗑️ [{team}] Stale frame 폐기: seq={seq} (이미 seq={last}까지 처리함)")
                continue
            elif seq > last + 1:
                print(f"⚠️ [{team}] 유실 의심! seq={last+1}부터 {seq-1}까지 안 옴")

            last_sequence[team] = seq
            latest_frames[team] = (seq, message)  # 받은 문자열 그대로 보관

        # 락 밖에서 DB 쪽으로 넘김 (검증을 통과한 프레임만 저장)
        if db is not None:
            db.submit((db.session_id, TEAM_ID[team], seq, recv_ns, data))

        metrics.record_handle((time.perf_counter() - t0) * 1000)


def stats_loop(db, metrics, interval):
    def p(v, f):
        return v[int(f * (len(v) - 1))] if v else 0.0

    while True:
        time.sleep(interval)
        handle, flush, written, dropped, failed = metrics.snapshot()
        handle.sort()
        flush.sort()
        qd = db.q.qsize() if db is not None and db.mode == "async" else 0
        avg_flush = sum(flush) / len(flush) if flush else 0.0
        print(
            f"📊 recv {len(handle)} | 처리시간 p99 {p(handle, 0.99):.3f}ms max {p(handle, 1.0):.3f}ms"
            f" | DB written {written} dropped {dropped} failed {failed} | queue {qd}"
            f" | flush {len(flush)}회 avg {avg_flush:.1f}ms max {p(flush, 1.0):.1f}ms",
            flush=True,
        )


async def ws_handler(websocket):
    connected_clients.add(websocket)
    print(f"클라이언트 연결됨! 현재 연결 수: {len(connected_clients)}")
    try:
        async for message in websocket:
            pass
    finally:
        connected_clients.remove(websocket)
        print(f"클라이언트 연결 끊김. 현재 연결 수: {len(connected_clients)}")


async def broadcaster_loop():
    last_sent_sequence = {}  # {"Home": n, "Away": n}

    while True:
        # 락은 스냅샷 복사하는 짧은 순간만 잡고, 네트워크 전송은 락 밖에서
        with lock:
            snapshot = dict(latest_frames)

        if connected_clients:
            for team, (seq, message) in snapshot.items():
                # 새 데이터가 아니면 재전송 안 함 -> UDP가 끊기면 WebSocket도 조용해짐
                if last_sent_sequence.get(team) == seq:
                    continue

                last_sent_sequence[team] = seq
                await asyncio.gather(
                    *(client.send(message) for client in list(connected_clients)),
                    return_exceptions=True,
                )

        await asyncio.sleep(0.04)


async def main(args):
    async with websockets.serve(ws_handler, "127.0.0.1", 8765):
        print(f"Aggregator 시작: UDP(9999) -> WebSocket(8765) [threaded, db-mode={args.db_mode}]")
        await broadcaster_loop()


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db-mode", choices=["off", "sync", "async"], default="async")
    ap.add_argument("--batch-size", type=int, default=100, help="이 개수가 모이면 flush")
    ap.add_argument("--flush-ms", type=int, default=200, help="첫 row 이후 이 시간이 지나면 flush")
    ap.add_argument("--queue-size", type=int, default=10000, help="async 큐 크기 (가득 차면 새 row 버림)")
    ap.add_argument("--db-delay-ms", type=int, default=0, help="flush 전에 인위적 지연 (느린 DB 흉내)")
    ap.add_argument("--stats-sec", type=float, default=5.0)
    ap.add_argument("--db-host", default="127.0.0.1")
    ap.add_argument("--db-port", type=int, default=3306)
    ap.add_argument("--db-user", default="tele")
    ap.add_argument("--db-password", default="tele_pw")
    ap.add_argument("--db-name", default="telemetry")
    return ap.parse_args()


if __name__ == "__main__":
    args = parse_args()
    metrics = Metrics()
    db = DbWriter(args, metrics) if args.db_mode != "off" else None
    if db is not None:
        print(f"DB 연결됨: session_id={db.session_id}, batch-size={args.batch_size}, flush-ms={args.flush_ms}")

    threading.Thread(target=udp_receiver, args=(db, metrics), daemon=True).start()
    threading.Thread(target=stats_loop, args=(db, metrics, args.stats_sec), daemon=True).start()

    try:
        asyncio.run(main(args))
    except KeyboardInterrupt:
        print("\n종료 중... 남은 row를 DB에 씁니다.")
    finally:
        if db is not None:
            db.close()
            print("DB flush 완료.")
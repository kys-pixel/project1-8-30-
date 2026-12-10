"""GIL이 있어도 read-modify-write 사이에 틈이 생기면 race condition이 난다.

counter += 1 같은 짧은 구간은 GIL 덕분에 우연히 항상 맞는 값이 나올 수 있어서
(= GIL이 race를 가림) time.sleep()으로 read와 write 사이 간격을 일부러 벌려서 재현한다.

사용법: python race_test.py
"""
import random
import threading
import time

N_THREADS = 2
N_ITER = 1000


def run(use_lock: bool) -> int:
    counter = 0
    lock = threading.Lock()

    def increment():
        nonlocal counter
        for _ in range(N_ITER):
            if use_lock:
                with lock:
                    current = counter
                    if random.random() < 0.5:
                        time.sleep(0.0001)  # lock 안이라 끼어들 수 없음
                    counter = current + 1
            else:
                current = counter
                if random.random() < 0.5:
                    time.sleep(0.0001)  # 이 틈에 다른 스레드가 같은 값을 읽음
                counter = current + 1

    threads = [threading.Thread(target=increment) for _ in range(N_THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return counter


if __name__ == "__main__":
    expected = N_THREADS * N_ITER
    print(f"기대값: {expected}")
    print(f"lock 없음: {run(use_lock=False)}  (기대값보다 작으면 race 발생)")
    print(f"lock 사용: {run(use_lock=True)}")
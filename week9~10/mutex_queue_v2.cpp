// Week 9 - Step 3-3: 바이너리 TelemetryPacket + mutex 큐 + sequence 검증
// 구조: [producer: UDP 수신 -> 크기 검증 -> 큐 push] --큐--> [consumer: pop -> 팀별 sequence 검사 + 지연 측정]
// 컴파일: g++ -std=c++17 -O2 -Wall -Wextra -pthread -o mutex_queue_v2 mutex_queue_v2.cpp
// 실행:   ./mutex_queue_v2   (다른 터미널에서 python run_all.py 0 --binary)

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <queue>
#include <thread>

using Clock = std::chrono::steady_clock;

// replay_server.py의 struct.pack("<QIBBH30f", ...)와 같은 레이아웃
struct TelemetryPacket {
    uint64_t timestamp_ns;  // 송신 시각 (Python time.time_ns, 벽시계)
    uint32_t sequence;
    uint8_t team;           // 0=Home, 1=Away
    uint8_t num_players;
    uint16_t reserved;
    float players[14][2];
    float ball[2];
};
static_assert(sizeof(TelemetryPacket) == 136, "TelemetryPacket must be 136 bytes");

struct Item {
    TelemetryPacket pkt;
    Clock::time_point recv_time;  // 수신 직후 시각 (큐 대기 + 락 경쟁 시간 측정용)
};

std::queue<Item> q;
std::mutex mtx;
std::condition_variable cv;

void producer() {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(9999);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (bind(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return;
    }

    char buf[4096];
    while (true) {
        ssize_t n = recvfrom(fd, buf, sizeof(buf), 0, nullptr, nullptr);
        if (n < 0) {
            perror("recvfrom");
            break;
        }
        if (static_cast<size_t>(n) != sizeof(TelemetryPacket)) {
            std::fprintf(stderr, "❌ 예상 밖 패킷 크기: %zd bytes (JSON 모드로 보내고 있나요?)\n", n);
            continue;
        }

        Item item;
        std::memcpy(&item.pkt, buf, sizeof(item.pkt));
        item.recv_time = Clock::now();

        {
            std::lock_guard<std::mutex> lock(mtx);
            q.push(item);
        }
        cv.notify_one();
    }
    close(fd);
}

void consumer() {
    // 팀별 sequence 추적 (0=Home, 1=Away)
    int64_t last_seq[2] = {-1, -1};
    bool seen[2] = {false, false};
    uint64_t lost_total = 0;
    uint64_t stale_total = 0;

    // 1초 윈도우 통계
    uint64_t count = 0;
    int64_t sum_q_us = 0, max_q_us = 0;
    int64_t sum_e2e_us = 0;
    auto window_start = Clock::now();

    while (true) {
        Item item;
        {
            std::unique_lock<std::mutex> lock(mtx);
            cv.wait(lock, [] { return !q.empty(); });
            item = q.front();
            q.pop();
        }  // 락 해제 — 아래 처리는 락 밖에서

        auto now = Clock::now();
        int64_t q_us =
            std::chrono::duration_cast<std::chrono::microseconds>(now - item.recv_time).count();

        // 송신 -> 처리 완료까지 (UDP 전달 + 큐 대기). 같은 머신이라 벽시계끼리 비교 가능
        int64_t wall_now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count();
        int64_t e2e_us = (wall_now_ns - static_cast<int64_t>(item.pkt.timestamp_ns)) / 1000;

        int team = item.pkt.team;
        if (team > 1) {
            std::fprintf(stderr, "❌ 알 수 없는 team 값: %d\n", team);
            continue;
        }
        int64_t seq = item.pkt.sequence;

        if (!seen[team]) {
            // 첫 패킷은 기준점 (start_idx부터 시작할 수 있으니 유실로 세지 않음)
            seen[team] = true;
            last_seq[team] = seq;
        } else if (seq <= last_seq[team]) {
            stale_total++;
            std::printf("🗑️ [%s] stale: seq=%lld (이미 %lld까지 처리함)\n", team == 0 ? "Home" : "Away",
                        (long long)seq, (long long)last_seq[team]);
        } else {
            if (seq > last_seq[team] + 1) {
                uint64_t gap = static_cast<uint64_t>(seq - last_seq[team] - 1);
                lost_total += gap;
                std::printf("⚠️ [%s] 유실 의심: seq=%lld~%lld (%llu개)\n", team == 0 ? "Home" : "Away",
                            (long long)(last_seq[team] + 1), (long long)(seq - 1),
                            (unsigned long long)gap);
            }
            last_seq[team] = seq;
        }

        count++;
        sum_q_us += q_us;
        max_q_us = std::max(max_q_us, q_us);
        sum_e2e_us += e2e_us;

        if (now - window_start >= std::chrono::seconds(1)) {
            std::printf("%llu pkts/s | queue avg %lld us, max %lld us | e2e avg %lld us | lost %llu, stale %llu (누적)\n",
                        (unsigned long long)count, (long long)(sum_q_us / (int64_t)count),
                        (long long)max_q_us, (long long)(sum_e2e_us / (int64_t)count),
                        (unsigned long long)lost_total, (unsigned long long)stale_total);
            count = 0;
            sum_q_us = 0;
            max_q_us = 0;
            sum_e2e_us = 0;
            window_start = now;
        }
    }
}

int main() {
    std::thread t_prod(producer);
    std::thread t_cons(consumer);
    t_prod.join();
    t_cons.join();
    return 0;
}
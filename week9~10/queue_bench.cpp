// Week 9 - Step 5: 큐 벤치마크 (mutex vs lock-free SPSC, 메모리 오더/인덱스 캐싱 변형 포함)
// 한 프로세스 안에서 producer 스레드 -> 큐 -> consumer 스레드로 TelemetryPacket을 흘려보내며 비교한다.
//
// 컴파일: g++ -std=c++17 -O2 -Wall -Wextra -pthread -o queue_bench queue_bench.cpp
// 실행:   ./queue_bench [total=2000000] [rate_pps=0] [runs=5]
//   rate_pps=0 : 제한 없이 최대 속도 (처리량/드롭률/CPU 효율 측정용)
//   rate_pps>0 : 해당 속도로 고정 (중앙값 지연 측정용, 예: 200000, 1000000)
//
// 측정 항목: 처리량, 지연(p50/p99/p99.9/max), 드롭률, 패킷당 CPU 시간, 순서/개수 정합성
//
// Step 4 대비 바뀐 점
//  1) 지연 측정을 SAMPLE_EVERY개 중 1개만 한다. 패킷마다 clock을 읽으면(약 25ns) 그 비용이 처리량의
//     상한이 되어서 큐 자체의 성능이 가려지기 때문이다. (Step 4의 SPSC 처리량은 이 영향을 받았을 가능성이 큼)
//  2) SPSC 변형 추가: memory_order(acq/rel vs seq_cst), index 캐싱(producer/consumer가 상대 index를 매번 읽지 않음)

#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

#include "packet.h"

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#define CPU_RELAX() _mm_pause()
#else
#define CPU_RELAX() ((void)0)
#endif

using Clock = std::chrono::steady_clock;

constexpr size_t CAP = 4096;  // 모든 큐 공통 용량 (2의 거듭제곱)
static_assert((CAP & (CAP - 1)) == 0, "CAP must be a power of two");

constexpr uint64_t SAMPLE_EVERY = 16;  // 지연은 16개 중 1개만 측정 (2의 거듭제곱)
static_assert((SAMPLE_EVERY & (SAMPLE_EVERY - 1)) == 0, "SAMPLE_EVERY must be a power of two");

static inline uint64_t now_ns() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

static void pin_to_core(int core) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(core, &set);
    if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set) != 0) {
        static std::once_flag flag;
        std::call_once(flag, [] { std::fprintf(stderr, "warn: 코어 고정(affinity) 실패, 고정 없이 진행\n"); });
    }
}

// ---------------------------------------------------------------------------
// 큐 1: std::queue + mutex  (지금까지 쓴 baseline. 내부적으로 힙 할당 발생)
// ---------------------------------------------------------------------------
class StdQueueMutex {
public:
    bool try_push(const TelemetryPacket& p) {
        std::lock_guard<std::mutex> lock(m_);
        if (q_.size() >= CAP) return false;
        q_.push(p);
        return true;
    }
    bool try_pop(TelemetryPacket& out) {
        std::lock_guard<std::mutex> lock(m_);
        if (q_.empty()) return false;
        out = q_.front();
        q_.pop();
        return true;
    }

private:
    std::mutex m_;
    std::queue<TelemetryPacket> q_;
};

// ---------------------------------------------------------------------------
// 큐 2: 고정 크기 링버퍼 + mutex  (할당 없음. "락 자체의 비용"만 분리해서 보기 위한 큐)
// ---------------------------------------------------------------------------
class MutexRing {
public:
    MutexRing() : buf_(CAP) {}
    bool try_push(const TelemetryPacket& p) {
        std::lock_guard<std::mutex> lock(m_);
        if (tail_ - head_ == CAP) return false;
        buf_[tail_ & (CAP - 1)] = p;
        tail_++;
        return true;
    }
    bool try_pop(TelemetryPacket& out) {
        std::lock_guard<std::mutex> lock(m_);
        if (head_ == tail_) return false;
        out = buf_[head_ & (CAP - 1)];
        head_++;
        return true;
    }

private:
    std::mutex m_;
    std::vector<TelemetryPacket> buf_;
    size_t head_ = 0;
    size_t tail_ = 0;
};

// ---------------------------------------------------------------------------
// 큐 3~6: lock-free SPSC 링버퍼
//   head: consumer만 쓰고 producer가 읽음 / tail: producer만 쓰고 consumer가 읽음
//
//   Idx   : IdxPacked(head/tail이 같은 캐시 라인) vs IdxPadded(alignas(64)로 분리)
//   Order : AcqRel(최소한의 순서 보장) vs SeqCst(atomic 기본값. x86에서 store가 full barrier가 됨)
//   Cached: true면 producer는 cached_head_, consumer는 cached_tail_을 두고,
//           "가득 찼다/비었다"고 보일 때만 상대 index를 다시 읽는다 (캐시 라인 왕복 감소)
// ---------------------------------------------------------------------------
struct IdxPacked {
    std::atomic<size_t> head{0};
    std::atomic<size_t> tail{0};
};
struct IdxPadded {
    alignas(64) std::atomic<size_t> head{0};
    alignas(64) std::atomic<size_t> tail{0};
};

struct AcqRel {
    static constexpr std::memory_order self_load = std::memory_order_relaxed;   // 내가 쓰는 index는 나만 바꿈
    static constexpr std::memory_order other_load = std::memory_order_acquire;  // 상대가 공개한 index
    static constexpr std::memory_order store = std::memory_order_release;       // 데이터 다룬 뒤 index 공개
};
struct SeqCst {
    static constexpr std::memory_order self_load = std::memory_order_seq_cst;
    static constexpr std::memory_order other_load = std::memory_order_seq_cst;
    static constexpr std::memory_order store = std::memory_order_seq_cst;
};

template <class Idx, class Order, bool Cached>
class SpscRing {
public:
    SpscRing() : buf_(CAP) {}

    bool try_push(const TelemetryPacket& p) {  // producer 스레드만 호출
        size_t t = idx_.tail.load(Order::self_load);
        if constexpr (Cached) {
            if (t - cached_head_ == CAP) {  // 가득 차 보일 때만 consumer의 head를 다시 읽음
                cached_head_ = idx_.head.load(Order::other_load);
                if (t - cached_head_ == CAP) return false;
            }
        } else {
            size_t h = idx_.head.load(Order::other_load);
            if (t - h == CAP) return false;
        }
        buf_[t & (CAP - 1)] = p;                    // 데이터를 먼저 쓰고
        idx_.tail.store(t + 1, Order::store);       // 그다음 tail 공개
        return true;
    }

    bool try_pop(TelemetryPacket& out) {  // consumer 스레드만 호출
        size_t h = idx_.head.load(Order::self_load);
        if constexpr (Cached) {
            if (h == cached_tail_) {  // 비어 보일 때만 producer의 tail을 다시 읽음
                cached_tail_ = idx_.tail.load(Order::other_load);
                if (h == cached_tail_) return false;
            }
        } else {
            size_t t = idx_.tail.load(Order::other_load);
            if (h == t) return false;
        }
        out = buf_[h & (CAP - 1)];                  // 데이터를 먼저 읽고
        idx_.head.store(h + 1, Order::store);       // 그다음 슬롯 반납
        return true;
    }

private:
    std::vector<TelemetryPacket> buf_;
    alignas(64) Idx idx_;
    alignas(64) size_t cached_head_ = 0;  // producer 스레드 전용 (다른 스레드가 건드리지 않는 캐시 라인)
    alignas(64) size_t cached_tail_ = 0;  // consumer 스레드 전용
};

// ---------------------------------------------------------------------------
// 벤치마크 하니스
// ---------------------------------------------------------------------------
struct Result {
    double mpps = 0;      // consumer가 처리한 패킷/초 (백만 단위)
    double p50_us = 0, p99_us = 0, p999_us = 0, max_us = 0;
    double drop_pct = 0;  // producer가 큐가 가득 차서 버린 비율
    double cpu_ns_per_pkt = 0;
    uint64_t ooo = 0;     // 순서가 뒤집힌 패킷 수 (0이어야 정상)
    bool ok = false;      // 받은 수 + 버린 수 == 보낸 수 && ooo == 0
};

template <class Q>
Result run_once(uint64_t total, double rate_pps, bool pin) {
    Q q;
    std::vector<uint32_t> lat;
    lat.reserve(total / SAMPLE_EVERY + 1);

    std::atomic<bool> go{false};
    std::atomic<bool> done{false};
    uint64_t dropped = 0, received = 0, ooo = 0;
    uint64_t t_start_ns = 0, t_end_ns = 0;

    rusage r0{}, r1{};
    getrusage(RUSAGE_SELF, &r0);

    std::thread cons([&] {
        if (pin) pin_to_core(1);
        TelemetryPacket p;
        bool have_last = false;
        uint32_t last = 0;
        while (!go.load(std::memory_order_acquire)) CPU_RELAX();

        for (;;) {
            bool got = q.try_pop(p);
            if (!got) {
                if (done.load(std::memory_order_acquire)) {
                    got = q.try_pop(p);  // done을 본 뒤 한 번 더 확인해야 마지막 패킷을 놓치지 않음
                    if (!got) break;
                } else {
                    CPU_RELAX();
                    continue;
                }
            }
            if (p.timestamp_ns != 0) {  // 표본으로 뽑힌 패킷만 지연 측정
                uint64_t d = now_ns() - p.timestamp_ns;
                lat.push_back(d > UINT32_MAX ? UINT32_MAX : static_cast<uint32_t>(d));
            }
            if (have_last && p.sequence <= last) ooo++;
            last = p.sequence;
            have_last = true;
            received++;
        }
        t_end_ns = now_ns();
    });

    std::thread prod([&] {
        if (pin) pin_to_core(0);
        TelemetryPacket p;
        std::memset(&p, 0, sizeof(p));
        const double interval_ns = rate_pps > 0 ? 1e9 / rate_pps : 0.0;
        while (!go.load(std::memory_order_acquire)) CPU_RELAX();

        t_start_ns = now_ns();
        for (uint64_t i = 0; i < total; i++) {
            if (interval_ns > 0) {
                uint64_t target = t_start_ns + static_cast<uint64_t>(static_cast<double>(i) * interval_ns);
                while (now_ns() < target) CPU_RELAX();
            }
            p.sequence = static_cast<uint32_t>(i);
            p.timestamp_ns = ((i & (SAMPLE_EVERY - 1)) == 0) ? now_ns() : 0;  // 0이면 "측정 안 함"
            if (!q.try_push(p)) dropped++;  // 가득 차면 기다리지 않고 버림 (실시간 정책)
        }
        done.store(true, std::memory_order_release);
    });

    go.store(true, std::memory_order_release);
    prod.join();
    cons.join();
    getrusage(RUSAGE_SELF, &r1);

    auto tv = [](const timeval& t) { return static_cast<double>(t.tv_sec) + static_cast<double>(t.tv_usec) * 1e-6; };
    double cpu_s = (tv(r1.ru_utime) + tv(r1.ru_stime)) - (tv(r0.ru_utime) + tv(r0.ru_stime));

    Result r;
    double elapsed_s = static_cast<double>(t_end_ns - t_start_ns) / 1e9;
    r.mpps = elapsed_s > 0 ? static_cast<double>(received) / elapsed_s / 1e6 : 0;
    r.drop_pct = 100.0 * static_cast<double>(dropped) / static_cast<double>(total);
    r.cpu_ns_per_pkt = received ? cpu_s * 1e9 / static_cast<double>(received) : 0;
    r.ooo = ooo;
    r.ok = (received + dropped == total) && ooo == 0;

    if (!lat.empty()) {
        std::sort(lat.begin(), lat.end());
        auto pct = [&](double f) { return lat[static_cast<size_t>(f * static_cast<double>(lat.size() - 1))] / 1000.0; };
        r.p50_us = pct(0.50);
        r.p99_us = pct(0.99);
        r.p999_us = pct(0.999);
        r.max_us = lat.back() / 1000.0;
    }
    return r;
}

static double median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

struct Entry {
    const char* name;
    Result (*fn)(uint64_t, double, bool);
    std::vector<Result> res;
};

int main(int argc, char** argv) {
    uint64_t total = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2000000;
    double rate = argc > 2 ? std::atof(argv[2]) : 0.0;
    int runs = argc > 3 ? std::atoi(argv[3]) : 5;
    if (total < 10 || total > UINT32_MAX || runs < 1) {
        std::fprintf(stderr, "사용법: %s [total(10~4294967295)] [rate_pps] [runs>=1]\n", argv[0]);
        return 1;
    }
    unsigned cores = std::thread::hardware_concurrency();
    bool pin = cores >= 2;

    std::vector<Entry> entries = {
        {"std::queue + mutex", run_once<StdQueueMutex>, {}},
        {"ring + mutex", run_once<MutexRing>, {}},
        {"SPSC acq/rel, packed idx", run_once<SpscRing<IdxPacked, AcqRel, false>>, {}},
        {"SPSC acq/rel, padded idx", run_once<SpscRing<IdxPadded, AcqRel, false>>, {}},
        {"SPSC seq_cst, padded idx", run_once<SpscRing<IdxPadded, SeqCst, false>>, {}},
        {"SPSC acq/rel, padded + cached idx", run_once<SpscRing<IdxPadded, AcqRel, true>>, {}},
    };

    std::printf("packets=%llu, rate=%s, runs=%d, cores=%u, pinning=%s, capacity=%zu, packet=%zuB, latency sampling=1/%llu\n",
                (unsigned long long)total, rate > 0 ? (std::to_string((long long)rate) + " pps").c_str() : "unlimited",
                runs, cores, pin ? "on" : "off", CAP, sizeof(TelemetryPacket), (unsigned long long)SAMPLE_EVERY);

    // 워밍업 (결과 버림): 캐시/페이지/CPU 주파수를 데운다
    for (auto& e : entries) e.fn(total / 10 + 1, rate, pin);

    // 큐를 번갈아 실행해서 시간 경과에 따른 환경 변화가 한 큐에만 몰리지 않게 함
    for (int r = 0; r < runs; r++) {
        for (auto& e : entries) e.res.push_back(e.fn(total, rate, pin));
        std::fprintf(stderr, "run %d/%d done\n", r + 1, runs);
    }

    std::printf("\n(각 값은 %d회 실행의 중앙값, 괄호는 최소~최대)\n\n", runs);
    std::printf("| queue | throughput (Mpkt/s) | p50 (us) | p99 (us) | p99.9 (us) | max (us) | drop (%%) | CPU (ns/pkt) | check |\n");
    std::printf("|---|---|---|---|---|---|---|---|---|\n");
    for (auto& e : entries) {
        auto col = [&](double Result::*m) {
            std::vector<double> v;
            for (auto& r : e.res) v.push_back(r.*m);
            return median(v);
        };
        double thr_min = 1e18, thr_max = 0;
        bool all_ok = true;
        uint64_t ooo = 0;
        for (auto& r : e.res) {
            thr_min = std::min(thr_min, r.mpps);
            thr_max = std::max(thr_max, r.mpps);
            all_ok = all_ok && r.ok;
            ooo += r.ooo;
        }
        std::printf("| %s | %.2f (%.2f~%.2f) | %.2f | %.2f | %.2f | %.2f | %.1f | %.0f | %s |\n", e.name,
                    col(&Result::mpps), thr_min, thr_max, col(&Result::p50_us), col(&Result::p99_us),
                    col(&Result::p999_us), col(&Result::max_us), col(&Result::drop_pct),
                    col(&Result::cpu_ns_per_pkt), all_ok ? "OK" : ("FAIL ooo=" + std::to_string(ooo)).c_str());
    }
    return 0;
}
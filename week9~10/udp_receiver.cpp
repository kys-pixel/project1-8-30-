// Week 9 - Step 1: C++ UDP receiver (빈칸 채우기)
// 목표: replay_server.py가 보내는 패킷을 받아서 초당 패킷 수 / 바이트 수를 출력
// 컴파일: g++ -std=c++17 -O2 -Wall -Wextra -o udp_receiver udp_receiver.cpp
// 실행 전: Python aggregator를 꺼야 해요 (9999 포트 충돌)

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>

int main() {
    // TODO 1: UDP 소켓 생성
    // 힌트: socket(도메인, 타입, 프로토콜) — IPv4 + 데이터그램
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
        return 1;
    }

    // TODO 2: 127.0.0.1:9999 주소 구조체 채우기
    sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(9999);  // 힌트: 포트는 네트워크 바이트 오더로 (htons)
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    // TODO 3: 소켓에 주소 바인딩
    // 힌트: bind(fd, (sockaddr*)&addr, sizeof(addr)) — 실패하면 -1
    if (bind(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return 1;
    }
    std::printf("UDP receiver listening on 127.0.0.1:9999\n");

    char buf[4096];
    uint64_t packets = 0;
    uint64_t bytes = 0;
    auto window_start = std::chrono::steady_clock::now();

    while (true) {
        // TODO 4: 패킷 수신
        // 힌트: recvfrom(fd, 버퍼, 버퍼크기, 플래그, 송신자주소(nullptr 가능), 길이(nullptr 가능))
        // 반환값 = 받은 바이트 수 (ssize_t), 에러면 -1
        ssize_t n = recvfrom(fd, buf, sizeof(buf), 0, nullptr, nullptr);;
        if (n < 0) {
            perror("recvfrom");
            break;
        }

        packets++;
        bytes += static_cast<uint64_t>(n);

        // 1초마다 통계 출력
        auto now = std::chrono::steady_clock::now();
        if (now - window_start >= std::chrono::seconds(1)) {
            std::printf("%llu packets/s, %llu bytes/s\n",
                        (unsigned long long)packets, (unsigned long long)bytes);
            packets = 0;
            bytes = 0;
            window_start = now;
        }
    }

    close(fd);
    return 0;
}
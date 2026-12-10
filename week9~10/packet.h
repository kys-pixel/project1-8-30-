#pragma once
// TelemetryPacket: replay_server.py의 struct.pack("<QIBBH30f", ...)와 같은 레이아웃 (136바이트)
#include <cstdint>

struct TelemetryPacket {
    uint64_t timestamp_ns;  // 송신 시각
    uint32_t sequence;
    uint8_t team;           // 0=Home, 1=Away
    uint8_t num_players;
    uint16_t reserved;
    float players[14][2];
    float ball[2];
};
static_assert(sizeof(TelemetryPacket) == 136, "TelemetryPacket must be 136 bytes");
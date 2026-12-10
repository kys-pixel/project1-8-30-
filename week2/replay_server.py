import pandas as pd
import socket
import struct
import time
import json
import sys

# 커맨드라인 인자: team, csv_file, start_idx, [--binary]
binary = "--binary" in sys.argv
args = [a for a in sys.argv[1:] if a != "--binary"]

team = args[0] if len(args) > 0 else "Home"
csv_file = args[1] if len(args) > 1 else "Sample_Game_1_RawTrackingData_Home_Team.csv"
start_idx = int(args[2]) if len(args) > 2 else 0

df = pd.read_csv(csv_file, skiprows=2)

# (컬럼 정리)
new_columns = []
current_player = None
for col in df.columns:
    if col.startswith("Player") or col == "Ball":
        current_player = col
        new_columns.append(f"{col}_x")
    elif col.startswith("Unnamed"):
        new_columns.append(f"{current_player}_y")
    else:
        new_columns.append(col)
df.columns = new_columns


def frame_to_dict(row, team):
    players = []

    for col in df.columns:
        if col.endswith("_x") and col != "Ball_x":
            player_id = col.replace("_x", "")
            x = row[col]
            y = row[player_id + "_y"]

            # x나 y가 NaN이면(필드에 없는 선수) 리스트에 넣지 않음
            if pd.notna(x) and pd.notna(y):
                # 팀 이름을 접두어로 붙여서 Home/Away 구분
                players.append({"id": f"{team}_{player_id}", "x": x, "y": y})

    # ball도 NaN이면 None으로 바꿔서 보내기
    ball_x = row["Ball_x"]
    ball_y = row["Ball_y"]
    ball = {
        "x": ball_x if pd.notna(ball_x) else None,
        "y": ball_y if pd.notna(ball_y) else None
    }

    return {
        "frame": int(row["Frame"]),
        "time": row["Time [s]"],
        "players": players,
        "ball": ball,
        "team": team
    }


# ---- 바이너리 패킷 (C++ TelemetryPacket 136바이트와 같은 레이아웃) ----
# timestamp_ns(Q 8) + sequence(I 4) + team(B 1) + num_players(B 1) + reserved(H 2)
# + players 14명 x (x, y) float 28개 + ball (x, y) float 2개 = 30f
PACKET_FMT = "<QIBBH30f"
assert struct.calcsize(PACKET_FMT) == 136

# 선수 x 컬럼을 df 컬럼 순서대로 고정 (슬롯 위치가 곧 선수 구분 역할)
player_x_cols = [c for c in df.columns if c.endswith("_x") and c != "Ball_x"]
assert len(player_x_cols) == 14, f"선수 컬럼이 {len(player_x_cols)}개예요 (14개여야 함)"


def frame_to_binary(row, team, sequence):
    floats = []
    valid = 0
    for col in player_x_cols:
        x = row[col]
        y = row[col[:-2] + "_y"]
        if pd.notna(x) and pd.notna(y):
            floats += [x, y]
            valid += 1
        else:
            # JSON은 None으로 바꿔야 했지만, 바이너리 float는 NaN을 그대로 넣어도 됨
            floats += [float("nan"), float("nan")]

    bx, by = row["Ball_x"], row["Ball_y"]
    floats += [bx if pd.notna(bx) else float("nan"),
               by if pd.notna(by) else float("nan")]

    return struct.pack(
        PACKET_FMT,
        time.time_ns(),
        sequence,
        0 if team == "Home" else 1,
        valid,
        0,
        *floats,
    )


sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
server_address = ("127.0.0.1", 9999)

df_to_send = df.iloc[start_idx:]
sequence = start_idx

print(f"[{team}] start_idx: {start_idx}, mode: {'binary' if binary else 'json'}")

for idx, row in df_to_send.iterrows():
    if binary:
        packet = frame_to_binary(row, team, sequence)
        sequence += 1
        sock.sendto(packet, server_address)

        if idx % 250 == 0:
            print(f"[{team}] Sent binary seq={sequence - 1}, {len(packet)} bytes")
    else:
        frame_dict = frame_to_dict(row, team)
        frame_dict["sequence"] = sequence
        sequence += 1

        message = json.dumps(frame_dict)
        sock.sendto(message.encode(), server_address)

        if idx % 250 == 0:
            print(f"[{team}] Sent frame {frame_dict['frame']}, players: {len(frame_dict['players'])}")

    time.sleep(0.04)
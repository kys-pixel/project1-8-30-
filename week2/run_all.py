import subprocess
import sys

# 사용법: python run_all.py [start_idx] [--binary]
args = [a for a in sys.argv[1:] if a != "--binary"]
start_idx = args[0] if args else "0"
extra = ["--binary"] if "--binary" in sys.argv else []

print("🚀 Home/Away 트래킹 데이터 송신 프로세스를 동시 시작합니다...")

# Home 팀 프로세스 백그라운드 실행
p_home = subprocess.Popen([
    "python",
    "replay_server.py",
    "Home",
    "Sample_Game_1_RawTrackingData_Home_Team.csv",
    start_idx,
    *extra,
])

# Away 팀 프로세스 백그라운드 실행
p_away = subprocess.Popen([
    "python",
    "replay_server.py",
    "Away",
    "Sample_Game_1_RawTrackingData_Away_Team.csv",
    start_idx,
    *extra,
])

try:
    # 두 프로세스가 끝날 때까지 대기
    p_home.wait()
    p_away.wait()
except KeyboardInterrupt:
    print("\n🛑 사용자에 의해 종료되었습니다. 하위 프로세스를 정리합니다.")
    p_home.terminate()
    p_away.terminate()
    p_home.wait()  # 실제로 종료될 때까지 대기
    p_away.wait()
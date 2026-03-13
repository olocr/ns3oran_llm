#!/bin/bash

# 색상 정의
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}NS-3 + Watchdog 자동 실행 스크립트${NC}"
echo -e "${GREEN}========================================${NC}"

# 1. 기존 DB 삭제 (선택)
read -p "기존 rl_state.db 삭제? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]
then
    rm -f ~/nsoran_LLM_mon_ns3/InfluxDB/rl_state.db
    echo -e "${YELLOW}✓ 기존 DB 삭제 완료${NC}"
fi

# 2. Watchdog 시작
echo -e "${GREEN}✓ Watchdog 시작...${NC}"
cd ~/nsoran_LLM_mon_ns3/InfluxDB
python3 sim_watcher_influx.py &
WATCHDOG_PID=$!
sleep 2  # Watchdog 초기화 대기

# 3. NS-3 실행
echo -e "${GREEN}✓ NS-3 시뮬레이션 시작 (10초)...${NC}"
cd ~/nsoran_LLM_mon_ns3
./ns3 run "scratch/4gnb_llmtest.cc --simTime=10"

# 4. 완료 대기
echo -e "${YELLOW}✓ NS-3 시뮬레이션 완료, Watchdog 종료 대기 (5초)...${NC}"
sleep 5

# 5. Watchdog 종료
kill $WATCHDOG_PID 2>/dev/null
echo -e "${GREEN}✓ Watchdog 종료${NC}"

# 6. 결과 확인
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}데이터 수집 결과${NC}"
echo -e "${GREEN}========================================${NC}"
cd ~/nsoran_LLM_mon_ns3/InfluxDB
python3 SQLite_test2.py

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}완료!${NC}"
echo -e "${GREEN}========================================${NC}"

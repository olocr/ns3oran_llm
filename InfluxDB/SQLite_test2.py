import sqlite3
import json

conn = sqlite3.connect("rl_state.db")
cursor = conn.cursor()

# ====== 1. 전체 통계 ======
print("="*60)
print("전체 데이터 통계")
print("="*60)

tables = ["lte_cu_up", "gnb_cu_up", "lte_cu_cp", "gnb_cu_cp", "du"]
for table in tables:
    cursor.execute(f"SELECT COUNT(*) FROM {table}")
    count = cursor.fetchone()[0]
    print(f"{table:15s}: {count:5d}개 레코드")

# ====== 2. 셀별 UE 분포 ======
print("\n" + "="*60)
print("셀별 UE 분포 (gnb_cu_up)")
print("="*60)

cursor.execute("""
    SELECT cell_id, COUNT(DISTINCT ue_id) as ue_count
    FROM gnb_cu_up
    GROUP BY cell_id
    ORDER BY cell_id
""")

for row in cursor.fetchall():
    cell_id, ue_count = row
    print(f"Cell {cell_id}: {ue_count}개 UE")

# ====== 3. 타임스탬프 범위 ======
print("\n" + "="*60)
print("시뮬레이션 시간 범위")
print("="*60)

cursor.execute("""
    SELECT 
        MIN(timestamp) as start_time,
        MAX(timestamp) as end_time
    FROM lte_cu_up
""")

start_ns, end_ns = cursor.fetchone()
# ★ 수정: 마이크로초(1e6)로 나누어 정확한 '초'로 변환
start_s = start_ns / 1000000.0 
end_s = end_ns / 1000000.0
duration = end_s - start_s

print(f"시작: {start_s:.2f}초 (Unix Time)")
print(f"종료: {end_s:.2f}초 (Unix Time)")
print(f"지속: {duration:.2f}초")

# ====== 4. UE별 평균 처리량 ======
print("\n" + "="*60)
print("UE별 평균 처리량 (lte_cu_up)")
print("="*60)

cursor.execute("""
    SELECT ue_id, AVG(json_extract(metrics, '$."DRB.PdcpSduBitRateDl.UEID(pdcpThroughput)"')) as avg_throughput
    FROM lte_cu_up
    GROUP BY ue_id
    ORDER BY avg_throughput DESC
""")

for row in cursor.fetchall():
    ue_id, avg_throughput = row
    print(f"UE {ue_id:2d}: {avg_throughput:10.2f} bps")

# ====== 5. 시간대별 활성 UE 수 ======
print("\n" + "="*60)
print("시간대별 측정 횟수")
print("="*60)

cursor.execute("""
    SELECT 
        -- ★ 수정: 1e9 대신 마이크로초 기준인 1000000.0 으로 나눔
        timestamp / 1000000.0 as time_sec, 
        COUNT(*) as measurement_count
    FROM lte_cu_up
    GROUP BY timestamp
    ORDER BY timestamp DESC
    LIMIT 5
""")

for row in cursor.fetchall():
    time_sec, count = row
    print(f"시각 {time_sec:10.2f}초: {count}회 측정")

conn.close()
import sqlite3

# DB 연결
conn = sqlite3.connect("rl_state.db")
cursor = conn.cursor()

# lte_cu_up 테이블에서 데이터 꺼내보기
cursor.execute("SELECT * FROM lte_cu_up LIMIT 10;")
rows = cursor.fetchall()

for row in rows:
    print(row)

conn.close()
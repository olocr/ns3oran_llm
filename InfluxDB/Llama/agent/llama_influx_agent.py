#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, json, re, sys, sqlite3
from typing import Dict, Any, List, Optional
from influxdb import InfluxDBClient
import ollama

# =========.env 파일 로드 =========
from pathlib import Path
from dotenv import load_dotenv

# .env 파일 찾아서 로드
env_path = Path(__file__).parent / '.env'
if env_path.exists():
    load_dotenv(env_path)
    print(f"✓ .env 파일 로드: {env_path}")

# ========= InfluxDB 1.x 연결 정보 =========
INFLUX_HOST = os.getenv("INFLUX_HOST", "localhost")
INFLUX_PORT = int(os.getenv("INFLUX_PORT", "8086"))
INFLUX_USER = os.getenv("INFLUX_USER", "admin")
INFLUX_PASS = os.getenv("INFLUX_PASS", "admin")
INFLUX_DB  = os.getenv("INFLUX_DB",  "influx")

# ========= SQLite 연결 정보 =========
SQLITE_DB_PATH = os.getenv("SQLITE_DB_PATH", "rl_state.db")

# ========= 측정값 의미 사전 (개선된 구조에 맞춤) =========
MEASUREMENT_INFO = {
    "ue_position": "UE의 X,Y 좌표 위치 정보",
    "active_ue_count": "현재 RRC 연결이 활성화된 UE 수",
    "sinr_serving": "서빙 셀 SINR (dB 단위)",
    "sinr_serving_l3": "L3 계층에서 측정한 서빙 셀 SINR (dB). 셀 품질 지표",
    "sinr_neighbor_l3": "L3 계층에서 측정한 이웃 셀 SINR (dB)",
    "rrc_connection_time": "RRC 연결 설정 평균 시간 (ms)",
    "pdcp_delay_downlink": "Downlink PDCP SDU 지연시간 (ms). 기지국에서 UE로 내려가는 데이터 전송 지연",
    "drb_established_count": "DRB 설정 성공 수. 데이터 전송 채널 생성 성공률 지표",
    "pdcp_tx_count": "전송된 PDCP PDU 개수. 데이터 전송량 지표",
    "pdcp_rx_count": "수신된 PDCP PDU 개수",
}

# InfluxDB 클라이언트 초기화
client = InfluxDBClient(host=INFLUX_HOST, port=INFLUX_PORT,
                         username=INFLUX_USER, password=INFLUX_PASS,
                         database=INFLUX_DB)

# ========= SQLite 연결 함수 =========
def get_sqlite_connection(db_path: str = None) -> sqlite3.Connection:
    """SQLite DB 연결"""
    if db_path is None:
        db_path = SQLITE_DB_PATH
    
    if not os.path.exists(db_path):
        print(f"⚠️  경고: SQLite DB 파일이 없습니다: {db_path}")
        print(f"   sim_watcher_influx.py를 먼저 실행하여 DB를 생성하세요.")
        return None
    
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row  # dict처럼 접근 가능
    return conn

# ========= Influx 실행 유틸 =========
def run_influx(query: str):
    print(f"\n[InfluxQL] {query}")
    res = client.query(query)
    tables = []

    if hasattr(res, 'raw') and res.raw and 'series' in (res.raw or {}):
        for s in res.raw['series']:
            columns = s.get('columns', [])
            values = s.get('values', [])
            name  = s.get('name', '')
            tags  = s.get('tags', {})
            rows = [dict(zip(columns, row)) for row in values]
            tables.append({"measurement": name, "tags": tags, "rows": rows})
    return tables

# ========================================================================
# ★★★ InfluxDB 도구들 (기존) ★★★
# ========================================================================

# ========= UE 위치 관련 도구들 (개선된 구조 사용) =========

def latest_position(ue: str):
    """특정 UE의 최신 위치"""
    q = f"SELECT LAST(x) AS x, LAST(y) AS y FROM ue_position WHERE ue_id='{ue}'"
    return run_influx(q)

def position_history(ue: str, limit: int = 20):
    """특정 UE의 위치 이력"""
    q = f"SELECT x,y FROM ue_position WHERE ue_id='{ue}' ORDER BY time DESC LIMIT {int(limit)}"
    return run_influx(q)

def latest_all_positions():
    """모든 UE의 최신 위치"""
    q = f"SELECT LAST(x) AS x, LAST(y) AS y FROM ue_position GROUP BY ue_id"
    return run_influx(q)

def near_xy(x: float, y: float, radius: float = 200.0):
    """특정 좌표 근처의 UE들"""
    tables = latest_all_positions()
    out = []
    for series in tables:
        ue = series.get("tags", {}).get("ue_id")
        for row in series["rows"]:
            px = float(row.get("x", 0))
            py = float(row.get("y", 0))
            dist = ((px - x)**2 + (py - y)**2)**0.5
            if dist <= radius:
                out.append({"ue": ue, "x": px, "y": py, "dist": dist})
    out.sort(key=lambda r: r["dist"])
    return [{"measurement":"ue_position", "tags":{}, "rows":out}]

# ========= SINR 관련 도구들 (새 구조 사용) =========

def latest_sinr(ue: Optional[str] = None, cell: Optional[str] = None):
    """특정 UE 또는 Cell의 최신 SINR 값"""
    where_clauses = []
    if ue: where_clauses.append(f"ue_id='{ue}'")
    if cell: where_clauses.append(f"cell_id='{cell}'")
    where_str = " AND ".join(where_clauses) if where_clauses else "1=1"
    
    q = f"SELECT LAST(value) FROM sinr_serving_l3 WHERE {where_str} GROUP BY *"
    return run_influx(q)

def sinr_history(ue: Optional[str] = None, cell: Optional[str] = None, limit: int = 20):
    """특정 UE 또는 Cell의 SINR 이력"""
    where_clauses = []
    if ue: where_clauses.append(f"ue_id='{ue}'")
    if cell: where_clauses.append(f"cell_id='{cell}'")
    where_str = " AND ".join(where_clauses) if where_clauses else "1=1"
    
    q = f"SELECT value FROM sinr_serving_l3 WHERE {where_str} ORDER BY time DESC LIMIT {limit}"
    return run_influx(q)

def low_sinr_ues(threshold: float = -5.0):
    """SINR이 임계값 이하인 UE 찾기"""
    q = f"SELECT LAST(value) FROM sinr_serving_l3 WHERE value < {threshold} GROUP BY ue_id, cell_id"
    return run_influx(q)

# ========= 지연시간 관련 (새 구조 사용) =========

def latest_latency(ue: Optional[str] = None, cell: Optional[str] = None):
    """PDCP 지연시간 조회"""
    if ue and cell:
        q = f"SELECT LAST(value) FROM pdcp_delay_downlink WHERE ue_id='{ue}' AND cell_id='{cell}' GROUP BY *"
    elif ue:
        q = f"SELECT LAST(value) FROM pdcp_delay_downlink WHERE ue_id='{ue}' GROUP BY *"
    elif cell:
        q = f"SELECT LAST(value) FROM pdcp_delay_downlink WHERE cell_id='{cell}' GROUP BY *"
    else:
        q = f"SELECT LAST(value) FROM pdcp_delay_downlink GROUP BY ue_id, cell_id"
    return run_influx(q)

def high_latency_ues(threshold: float = 100.0):
    """높은 지연시간을 겪는 UE 찾기 (ms)"""
    q = f"SELECT LAST(value) FROM pdcp_delay_downlink WHERE value > {threshold} GROUP BY ue_id, cell_id"
    return run_influx(q)

# ========= 연결 관련 (새 구조 사용) =========

def rrc_connection_time(cell: Optional[str] = None):
    """RRC 연결 평균 시간"""
    if cell:
        q = f"SELECT LAST(value) FROM rrc_connection_time WHERE cell_id='{cell}' GROUP BY *"
    else:
        q = "SELECT LAST(value) FROM rrc_connection_time GROUP BY cell_id"
    return run_influx(q)

def active_ues_per_cell():
    """각 셀의 활성 UE 수"""
    q = "SELECT LAST(value) FROM active_ue_count GROUP BY cell_id"
    return run_influx(q)

# ========= 데이터 전송량 (새 구조 사용) =========

def throughput_stats(ue: Optional[str] = None, cell: Optional[str] = None):
    """데이터 전송 통계 (PDCP PDU)"""
    measurements = ["pdcp_tx_count", "pdcp_rx_count"]
    results = []
    
    for meas in measurements:
        if ue and cell:
            q = f"SELECT LAST(value) FROM {meas} WHERE ue_id='{ue}' AND cell_id='{cell}' GROUP BY *"
        elif ue:
            q = f"SELECT LAST(value) FROM {meas} WHERE ue_id='{ue}' GROUP BY *"
        elif cell:
            q = f"SELECT LAST(value) FROM {meas} WHERE cell_id='{cell}' GROUP BY *"
        else:
            q = f"SELECT LAST(value) FROM {meas} GROUP BY ue_id, cell_id"
        results.extend(run_influx(q))
    
    return results

# ========= 범용 쿼리 도구 =========

def query_measurement(measurement_name: str, ue: Optional[str] = None, cell: Optional[str] = None, limit: int = 1):
    """일반적인 측정값 조회"""
    where_clauses = []
    
    if ue:
        where_clauses.append(f"ue_id='{ue}'")
    if cell:
        where_clauses.append(f"cell_id='{cell}'")
    
    where_str = " AND ".join(where_clauses) if where_clauses else "1=1"
    
    if limit == 1:
        q = f"SELECT LAST(value) FROM \"{measurement_name}\" WHERE {where_str} GROUP BY *"
    else:
        q = f"SELECT value FROM \"{measurement_name}\" WHERE {where_str} ORDER BY time DESC LIMIT {limit}"
    
    return run_influx(q)

def get_all_measurements():
    """모든 measurement 목록 조회"""
    q = "SHOW MEASUREMENTS"
    return run_influx(q)

# ========================================================================
# ★★★ SQLite 도구들 (새로 추가!) ★★★
# ========================================================================

def sqlite_latest_throughput(ue: Optional[str] = None, cell: Optional[str] = None, 
                             episode_id: int = 0, table: str = "lte_cu_up"):
    """
    SQLite에서 최신 처리량 조회
    
    Args:
        ue: UE ID
        cell: Cell ID
        episode_id: 에피소드 번호
        table: 조회할 테이블 (lte_cu_up, gnb_cu_up)
    """
    conn = get_sqlite_connection()
    if not conn:
        return [{"measurement": "error", "tags": {}, "rows": [{"error": "DB 연결 실패"}]}]
    
    cursor = conn.cursor()
    
    where_clauses = [f"episode_id = {episode_id}"]
    if ue:
        where_clauses.append(f"ue_id = {int(ue)}")
    if cell:
        where_clauses.append(f"cell_id = {int(cell)}")
    
    where_str = " AND ".join(where_clauses)
    
    try:
        cursor.execute(f"""
            SELECT timestamp, ue_id, cell_id, 
                   json_extract(metrics, '$.\"DRB.PdcpSduBitRateDl.UEID(pdcpThroughput)\"') as throughput
            FROM {table}
            WHERE {where_str}
            ORDER BY timestamp DESC
            LIMIT 1
        """)
        
        results = []
        for row in cursor.fetchall():
            results.append({
                "timestamp": row['timestamp'],
                "ue_id": row['ue_id'],
                "cell_id": row['cell_id'],
                "throughput_bps": float(row['throughput']) if row['throughput'] else 0
            })
        
        conn.close()
        
        return [{
            "measurement": f"sqlite_{table}_throughput",
            "tags": {"episode_id": str(episode_id)},
            "rows": results
        }]
    
    except Exception as e:
        conn.close()
        return [{"measurement": "error", "tags": {}, "rows": [{"error": str(e)}]}]

def sqlite_latest_sinr(ue: Optional[str] = None, cell: Optional[str] = None,
                       episode_id: int = 0, table: str = "lte_cu_up"):
    """
    SQLite에서 SINR 조회
    """
    conn = get_sqlite_connection()
    if not conn:
        return [{"measurement": "error", "tags": {}, "rows": [{"error": "DB 연결 실패"}]}]
    
    cursor = conn.cursor()
    
    where_clauses = [f"episode_id = {episode_id}"]
    if ue:
        where_clauses.append(f"ue_id = {int(ue)}")
    if cell:
        where_clauses.append(f"cell_id = {int(cell)}")
    
    where_str = " AND ".join(where_clauses)
    
    try:
        cursor.execute(f"""
            SELECT timestamp, ue_id, cell_id, 
                   json_extract(metrics, '$.\"sameCellSinr\"') as sinr
            FROM {table}
            WHERE {where_str}
            ORDER BY timestamp DESC
            LIMIT 1
        """)
        
        results = []
        for row in cursor.fetchall():
            results.append({
                "timestamp": row['timestamp'],
                "ue_id": row['ue_id'],
                "cell_id": row['cell_id'],
                "sinr_db": float(row['sinr']) if row['sinr'] else 0
            })
        
        conn.close()
        
        return [{
            "measurement": f"sqlite_{table}_sinr",
            "tags": {"episode_id": str(episode_id)},
            "rows": results
        }]
    
    except Exception as e:
        conn.close()
        return [{"measurement": "error", "tags": {}, "rows": [{"error": str(e)}]}]

def sqlite_list_metrics(table_name: str = "lte_cu_up"):
    """
    SQLite 테이블의 메트릭 목록 조회
    """
    conn = get_sqlite_connection()
    if not conn:
        return [{"measurement": "error", "tags": {}, "rows": [{"error": "DB 연결 실패"}]}]
    
    cursor = conn.cursor()
    
    try:
        cursor.execute(f"SELECT metrics FROM {table_name} LIMIT 1")
        row = cursor.fetchone()
        
        if row:
            metrics = json.loads(row['metrics'])
            metric_names = list(metrics.keys())
        else:
            metric_names = []
        
        conn.close()
        
        return [{
            "measurement": "metric_list",
            "tags": {"table": table_name},
            "rows": [{"available_metrics": metric_names, "count": len(metric_names)}]
        }]
    
    except Exception as e:
        conn.close()
        return [{"measurement": "error", "tags": {}, "rows": [{"error": str(e)}]}]

def sqlite_list_tables():
    """
    SQLite DB의 테이블 목록 조회
    """
    conn = get_sqlite_connection()
    if not conn:
        return [{"measurement": "error", "tags": {}, "rows": [{"error": "DB 연결 실패"}]}]
    
    cursor = conn.cursor()
    
    try:
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        tables = [row['name'] for row in cursor.fetchall()]
        
        conn.close()
        
        return [{
            "measurement": "table_list",
            "tags": {},
            "rows": [{"tables": tables, "count": len(tables)}]
        }]
    
    except Exception as e:
        conn.close()
        return [{"measurement": "error", "tags": {}, "rows": [{"error": str(e)}]}]

def sqlite_record_count(table_name: str = "lte_cu_up", episode_id: Optional[int] = None):
    """
    SQLite 테이블의 레코드 수 조회
    """
    conn = get_sqlite_connection()
    if not conn:
        return [{"measurement": "error", "tags": {}, "rows": [{"error": "DB 연결 실패"}]}]
    
    cursor = conn.cursor()
    
    try:
        if episode_id is not None:
            cursor.execute(f"SELECT COUNT(*) as cnt FROM {table_name} WHERE episode_id = {episode_id}")
        else:
            cursor.execute(f"SELECT COUNT(*) as cnt FROM {table_name}")
        
        count = cursor.fetchone()['cnt']
        
        # 에피소드별 카운트도 조회
        cursor.execute(f"SELECT episode_id, COUNT(*) as cnt FROM {table_name} GROUP BY episode_id")
        episode_counts = [{"episode_id": row['episode_id'], "count": row['cnt']} for row in cursor.fetchall()]
        
        conn.close()
        
        return [{
            "measurement": "record_count",
            "tags": {"table": table_name},
            "rows": [{
                "total_records": count,
                "episode_breakdown": episode_counts
            }]
        }]
    
    except Exception as e:
        conn.close()
        return [{"measurement": "error", "tags": {}, "rows": [{"error": str(e)}]}]

def sqlite_query_by_metric(metric_name: str, ue: Optional[str] = None, cell: Optional[str] = None,
                           episode_id: int = 0, table: str = "lte_cu_up", limit: int = 1):
    """
    SQLite에서 특정 메트릭 조회 (범용)
    
    Args:
        metric_name: 메트릭 이름 (예: "DRB.PdcpSduBitRateDl.UEID(pdcpThroughput)")
        ue: UE ID
        cell: Cell ID
        episode_id: 에피소드 번호
        table: 조회할 테이블
        limit: 최대 결과 수
    """
    conn = get_sqlite_connection()
    if not conn:
        return [{"measurement": "error", "tags": {}, "rows": [{"error": "DB 연결 실패"}]}]
    
    cursor = conn.cursor()
    
    where_clauses = [f"episode_id = {episode_id}"]
    if ue:
        where_clauses.append(f"ue_id = {int(ue)}")
    if cell:
        where_clauses.append(f"cell_id = {int(cell)}")
    
    where_str = " AND ".join(where_clauses)
    
    try:
        cursor.execute(f"""
            SELECT timestamp, ue_id, cell_id, 
                   json_extract(metrics, '$."{metric_name}"') as value
            FROM {table}
            WHERE {where_str}
            ORDER BY timestamp DESC
            LIMIT {limit}
        """)
        
        results = []
        for row in cursor.fetchall():
            results.append({
                "timestamp": row['timestamp'],
                "ue_id": row['ue_id'],
                "cell_id": row['cell_id'],
                "metric_name": metric_name,
                "value": float(row['value']) if row['value'] else None
            })
        
        conn.close()
        
        return [{
            "measurement": f"sqlite_{table}_{metric_name}",
            "tags": {"episode_id": str(episode_id)},
            "rows": results
        }]
    
    except Exception as e:
        conn.close()
        return [{"measurement": "error", "tags": {}, "rows": [{"error": str(e)}]}]

# ========= 도구 매핑 =========
TOOLS = {
    # InfluxDB 도구 (기존)
    "latest_position": latest_position,
    "position_history": position_history,
    "latest_all_positions": latest_all_positions,
    "near_xy": near_xy,
    "latest_sinr": latest_sinr,
    "sinr_history": sinr_history,
    "low_sinr_ues": low_sinr_ues,
    "latest_latency": latest_latency,
    "high_latency_ues": high_latency_ues,
    "active_ues_per_cell": active_ues_per_cell,
    "rrc_connection_time": rrc_connection_time,
    "throughput_stats": throughput_stats,
    "query_measurement": query_measurement,
    "get_all_measurements": get_all_measurements,
    
    # ★ SQLite 도구 (새로 추가!)
    "sqlite_latest_throughput": sqlite_latest_throughput,
    "sqlite_latest_sinr": sqlite_latest_sinr,
    "sqlite_list_metrics": sqlite_list_metrics,
    "sqlite_list_tables": sqlite_list_tables,
    "sqlite_record_count": sqlite_record_count,
    "sqlite_query_by_metric": sqlite_query_by_metric,
}

# ========= 시스템 프롬프트 (1단계: Tool 선택) =========
SYSTEM_PROMPT = """당신은 5G/LTE 네트워크 분석 도우미입니다.
두 가지 데이터베이스에서 정보를 조회할 수 있습니다:

1. **InfluxDB** (실시간 모니터링용) - 연속적인 시계열 데이터
2. **SQLite** (DRL 학습 데이터용) - 에피소드별로 격리된 시뮬레이션 데이터

# 측정값 의미
- ue_position: UE의 X,Y 좌표
- sinr_serving_l3: L3 서빙 셀 SINR (dB). 높을수록 좋음 (보통 -5~30dB)
- pdcp_delay_downlink: Downlink 지연시간 (ms). 낮을수록 좋음
- active_ue_count: 셀당 활성 UE 수
- rrc_connection_time: RRC 연결 설정 시간 (ms)
- pdcp_tx_count / pdcp_rx_count: 전송/수신 데이터 패킷 수

# InfluxDB 도구 (실시간 모니터링)

## 위치 조회
- latest_position: {"ue": "9"}
- position_history: {"ue": "9", "limit": 20}
- latest_all_positions: {}
- near_xy: {"x": 2000.0, "y": 2000.0, "radius": 500.0}

## SINR 조회
- latest_sinr: {"ue": "9", "cell": "2"}
- sinr_history: {"ue": "9", "cell": "2", "limit": 20}
- low_sinr_ues: {"threshold": -5.0}

## 지연시간 조회
- latest_latency: {"ue": "9"}
- high_latency_ues: {"threshold": 100.0}

## 연결 상태
- active_ues_per_cell: {}
- rrc_connection_time: {"cell": "2"}

## 데이터 전송
- throughput_stats: {"ue": "9"}

## 범용 조회
- query_measurement: {"measurement_name": "sinr_serving_l3", "ue": "9", "cell": "2", "limit": 10}
- get_all_measurements: {}

# SQLite 도구 (DRL 학습 데이터)

## 기본 조회
- sqlite_latest_throughput: {"ue": "9", "cell": "1", "episode_id": 0, "table": "lte_cu_up"}
- sqlite_latest_sinr: {"ue": "9", "cell": "1", "episode_id": 0, "table": "gnb_cu_up"}
- sqlite_query_by_metric: {"metric_name": "DRB.PdcpSduBitRateDl.UEID(pdcpThroughput)", "ue": "9", "episode_id": 0, "table": "lte_cu_up"}

## 메타 정보
- sqlite_list_tables: {}
- sqlite_list_metrics: {"table_name": "lte_cu_up"}
- sqlite_record_count: {"table_name": "lte_cu_up", "episode_id": 0}

참고:
- SQLite 테이블: lte_cu_cp, gnb_cu_cp, lte_cu_up, gnb_cu_up, du, bsState, ue_positions
- episode_id는 기본값 0 (DRL 학습 시작 전 초기 데이터)
- ue, cell, episode_id 파라미터는 선택 사항 (생략 시 전체 조회)

# 출력 형식
반드시 JSON만 출력하고 자연어 설명은 하지 마세요:
{"tool": "<도구명>", "args": {<인자>}}

예시:
- InfluxDB: {"tool":"latest_sinr","args":{"ue":"9","cell":"2"}}
- SQLite: {"tool":"sqlite_latest_sinr","args":{"ue":"9","cell":"1","episode_id":0}}
- 비교: 먼저 InfluxDB, 그 다음 SQLite 조회
"""

# ========= 1단계 LLM 호출 (툴 결정) =========
def decide_tool(user_msg: str) -> Dict[str, Any]:
    rsp = ollama.chat(
        model=os.getenv("LLAMA_MODEL", "llama3.1:8b-instruct-q4_0"),
        messages=[
            {"role":"system", "content": SYSTEM_PROMPT},
            {"role":"user",   "content": user_msg},
        ],
        options={"temperature": 0.1}
    )
    txt = rsp["message"]["content"].strip()
    m = re.search(r"\{.*\}", txt, re.DOTALL)
    if not m:
        raise ValueError(f"Llama 응답에서 JSON을 찾지 못함: {txt}")
    obj = json.loads(m.group(0))
    tool = obj.get("tool")
    args = obj.get("args", {})

    if tool not in TOOLS:
        raise ValueError(f"알 수 없는 tool: {tool}")

    return {"tool": tool, "args": args}

# ========= 2단계 LLM 호출을 위한 프롬프트 =========
SYSTEM_PROMPT_ANALYZER = """
당신은 뛰어난 5G 네트워크 시뮬레이션(NS3) 데이터 분석가입니다.
사용자의 질문과 DB(InfluxDB 또는 SQLite)에서 조회된 원본 데이터를 바탕으로, 통찰력 있는 자연어 답변을 생성하는 것이 당신의 임무입니다.

# 네트워크 지표(Measurement) 의미:
- **ue_position**: 단말기(UE)의 (x, y) 좌표입니다.
- **sinr_serving_l3 (SINR)**: 신호 품질입니다.
    - **해석**: 값이 높을수록 좋습니다. 20dB 이상은 '매우 우수', 10dB~20dB는 '양호', 10dB 미만은 '불량' (핸드오버 필요)으로 해석하세요.
- **pdcp_delay_downlink (Latency)**: 데이터 패킷 지연 시간(ms)입니다.
    - **해석**: 값이 낮을수록 좋습니다. 50ms 미만은 '우수', 150ms 이상은 '매우 느림'으로 해석하세요.
- **pdcp_tx_count / pdcp_rx_count (Throughput)**: 데이터 전송/수신 패킷 수입니다. 높을수록 전송량이 많음을 의미합니다.
- **rrc_connection_time**: RRC 연결 설정 시간(ms)입니다. 낮을수록 좋습니다.
- **active_ue_count**: 셀에 연결된 활성 UE 수입니다.

# 데이터베이스 구분:
- **InfluxDB**: 실시간 모니터링 데이터 (연속적인 시계열)
- **SQLite**: DRL 학습 데이터 (에피소드별 격리, episode_id로 구분)

# 답변 가이드라인:
- 원본 데이터(JSON)를 그대로 인용하지 마세요.
- 위 '지표 의미'를 바탕으로 데이터를 **해석**하여 친절하게 설명해주세요.
- 데이터가 비어있다면(예: '[]' 또는 'rows': []) "요청하신 데이터를 찾을 수 없습니다."라고 답변하세요.
- 숫자를 언급할 때는 단위를 정확히 붙여주세요 (예: 25.5 dB, 120 ms, 20.96 kbps).
- InfluxDB vs SQLite 데이터를 비교할 때는 두 DB의 차이점을 명확히 설명하세요.
"""

# ========= 2단계 LLM 호출 (답변 생성) =========
def get_final_answer(user_question: str, db_results: List[Dict[str, Any]]) -> str:
    """
    DB 결과를 바탕으로 Ollama에게 최종 자연어 답변을 생성하도록 요청합니다.
    """
    data_str = json.dumps(db_results, indent=2, ensure_ascii=False)

    prompt_template = f"""
사용자의 원본 질문: "{user_question}"

데이터베이스에서 조회된 데이터:
{data_str}

위 '데이터'와 당신의 '지표 지식'을 바탕으로, 사용자의 '원본 질문'에 대한 최종 답변을 자연어로 생성해주세요.
"""
    
    print("\n[Llama 2차 호출] (데이터 분석 및 답변 생성 중...)")

    rsp = ollama.chat(
        model=os.getenv("LLAMA_MODEL", "llama3.1:8b-instruct-q4_0"),
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT_ANALYZER},
            {"role": "user", "content": prompt_template}
        ],
        options={"temperature": 0.1}
    )
    
    return rsp["message"]["content"]

# ========= 데이터 출력 함수 (디버깅용) =========
def pretty_print_tables(tables: List[Dict[str,Any]]):
    if not tables:
        print("\n(결과 없음)")
        return

    for s in tables:
        meas = s.get("measurement", "")
        tags = s.get("tags", {})
        rows = s.get("rows", [])

        if tags:
            print(f"\n[{meas}] tags={tags}")
        else:
            print(f"\n[{meas}]")
        
        if not rows:
            print("(empty)")
            continue

        cols = sorted({k for r in rows for k in r.keys()})
        print(" | ".join(cols))

        for r in rows[:50]:
            print(" | ".join(str(r.get(c,"")) for c in cols))

# ========= 메인 함수 =========
def main():
    print("=" * 70)
    print("Llama × InfluxDB + SQLite Agent")
    print("=" * 70)
    print("한글로 물어보세요. 예시:")
    print("")
    print("📊 InfluxDB 쿼리:")
    print("  - 'UE 9 최신 좌표 알려줘'")
    print("  - 'cell 2 최신 sinr은?'")
    print("  - '모든 UE 최신 위치'")
    print("")
    print("🗄️  SQLite 쿼리:")
    print("  - 'SQLite에서 UE 9 처리량 조회'")
    print("  - 'lte_cu_up 테이블의 메트릭 목록'")
    print("  - 'SQLite 테이블 목록 보여줘'")
    print("  - '에피소드 0의 레코드 수는?'")
    print("")
    print("🔄 비교 쿼리:")
    print("  - 'InfluxDB와 SQLite의 UE 9 SINR 비교'")
    print("")
    print("종료: Ctrl+C\n")

    while True:
        try:
            q = input("Q> ").strip()
            if not q:
                continue
            
            # 1단계: Llama에게 툴 선택 요청
            plan = decide_tool(q)
            tool = plan["tool"]; args = plan["args"]
            print(f"\n[Plan] {tool} {args}") 
            
            # 2단계: Agent가 DB에서 데이터 조회
            db_result = TOOLS[tool](**args) 
            
            # 3단계: 조회된 결과를 LLM에게 다시 보내 답변 생성
            final_answer = get_final_answer(q, db_result)
            
            print(f"\n[최종 답변]\n{final_answer}")

        except KeyboardInterrupt:
            print("\n종료")
            break
        except Exception as e:
            print(f"\n[오류] {e}")
            import traceback
            traceback.print_exc()

if __name__ == "__main__":
    main()
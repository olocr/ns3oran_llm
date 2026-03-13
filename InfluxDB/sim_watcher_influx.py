import csv
import os
import re
from typing import Dict, List, Set, Tuple
from watchdog.events import PatternMatchingEventHandler
from watchdog.observers import Observer
import threading
import time
from influxdb import InfluxDBClient
import sqlite3
import json

# 중복 검사 제거 & 북마크 방식 적용 완료
# ========== 전역 변수 ==========
CURRENT_EPISODE_ID = 0  
# WO-05: START_UNIX_TIME 전역 변수 불필요로 제거됨

def init_sqlite_db(db_name="rl_state.db"):
    conn = sqlite3.connect(db_name)
    cursor = conn.cursor()

    tables = [
        "lte_cu_cp", "gnb_cu_cp",
        "lte_cu_up", "gnb_cu_up",
        "du", "bsState"
    ]

    for table in tables:
        cursor.execute(f'''
            CREATE TABLE IF NOT EXISTS {table} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                episode_id INTEGER DEFAULT 0,
                timestamp INTEGER NOT NULL,
                ue_id INTEGER,
                cell_id INTEGER NOT NULL,
                metrics TEXT NOT NULL
            )
        ''')
        cursor.execute(f'''
            CREATE INDEX IF NOT EXISTS idx_{table}_episode_time 
            ON {table}(episode_id, timestamp)
        ''')
        cursor.execute(f'''
            CREATE INDEX IF NOT EXISTS idx_{table}_ue 
            ON {table}(episode_id, ue_id, timestamp)
        ''')
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS ue_positions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            episode_id INTEGER DEFAULT 0,
            timestamp INTEGER NOT NULL,
            ue_id INTEGER NOT NULL,
            x REAL NOT NULL,
            y REAL NOT NULL
        )
    ''')
    cursor.execute('''
        CREATE INDEX IF NOT EXISTS idx_ue_positions_episode_time 
        ON ue_positions(episode_id, timestamp)
    ''')
    
    conn.commit()
    conn.close()
    print(f"✓ SQLite DB ({db_name}) 및 테이블 초기화 완료")

init_sqlite_db()

home_dir = os.path.expanduser("~")
lock = threading.Lock()

# ========= measurement 매핑 =========
METRIC_MAPPING = {
    'RRC.ConnMean': 'rrc_connection_time',
    'numActiveUes': 'active_ue_count',
    'sameCellSinr 3gpp encoded': 'sinr_serving_3gpp',  # WO-01 수정
    'sameCellSinr': 'sinr_serving',
    'L3 serving SINR 3gpp': 'sinr_serving_l3_3gpp',
    'L3 serving SINR': 'sinr_serving_l3',
    'L3 neigh SINR 3gpp': 'sinr_neighbor_l3_3gpp',
    'L3 neigh SINR': 'sinr_neighbor_l3',
    'DRB.EstabSucc.5QI.UEID': 'drb_established_count',
    'DRB.RelActNbr.5QI.UEID': 'drb_released_count',
    # WO-04: UE별 PDCP 지연 추가 (더 긴 키워드이므로 우선 매칭됨)
    'DRB.PdcpSduDelayDl.UEID': 'pdcp_delay_downlink_ue',
    'DRB.PdcpSduDelayDl': 'pdcp_delay_downlink',
    # WO-02: Byte 단위 컬럼을 Count 단위보다 먼저 매칭되도록 추가
    'txPdcpPduBytesLteRlc': 'pdcp_tx_bytes_lte_rlc',
    'rxPdcpPduBytesLteRlc': 'pdcp_rx_bytes_lte_rlc', 
    'txPdcpPduLteRlc': 'pdcp_tx_count',
    'rxPdcpPduLteRlc': 'pdcp_rx_count',
    'eNB id': 'enb_id',
    'L3 serving Id': 'serving_cell_id',
    'L3 neigh Id': 'neighbor_cell_id',
}

# WO-06: InfluxDB measurement로 저장하지 않고 건너뛸 식별자 컬럼들
SKIP_COLUMNS = {
    "timestamp", "ueImsiComplete",  # 공통
    "plmId", "nrCellId", "qci",     # DU 전용
    "eNB id",                       # CU-CP LTE 전용
    "UE (imsi)"                     # CU-CP NR 전용 (ueImsiComplete와 중복)
}

class ImprovedSimWatcher(PatternMatchingEventHandler):
    patterns = ['cu-up-cell-*.txt', 'cu-cp-cell-*.txt', 'du-cell-*.txt', 'ue_positions.txt', 'bsState.txt']
    
    influx_host = "localhost"
    influx_port = 8086
    influx_user = 'admin'
    influx_password = 'admin'
    db_name = 'influx'
    
    client = InfluxDBClient(
        host=influx_host,
        port=influx_port,
        username=influx_user,
        password=influx_password,
        database=db_name
    )
    
    client.create_database(db_name)

    def __init__(self, directory):
        PatternMatchingEventHandler.__init__(
            self, patterns=self.patterns, ignore_patterns=[], ignore_directories=True, case_sensitive=False
        )
        self.directory = directory
        self.file_positions = {}
        self.file_headers = {}
        print("✓ Watchdog 시작")

    def _parse_metric_name(self, field_name: str) -> Tuple[str, str]:
        clean_name = re.sub(r'\([^)]*\)', '', field_name).strip()
        # 긴 키부터 검색 -> 짧은 키에 의한 조기 매칭 방지 (WO-01, WO-02, WO-04 반영)
        for old_name in sorted(METRIC_MAPPING, key=len, reverse=True):
            if old_name in field_name:
                new_name = METRIC_MAPPING[old_name]
                return new_name, self._get_metric_type(new_name)
        metric_name = clean_name.lower().replace(' ', '_').replace('.', '_')
        return metric_name, self._get_metric_type(metric_name)
    
    def _get_metric_type(self, metric_name: str) -> str:
        if 'sinr' in metric_name: return 'radio_quality'
        elif 'delay' in metric_name or 'latency' in metric_name: return 'latency'
        elif 'drb' in metric_name: return 'bearer'
        elif 'rrc' in metric_name: return 'connection'
        elif 'pdcp' in metric_name: return 'throughput'
        elif 'count' in metric_name or 'ue' in metric_name: return 'statistics'
        else: return 'other'

    def _determine_layer(self, file_type: int) -> str:
        layer_map = {0: 'cu_up', 1: 'cu_cp', 2: 'du', 3: 'cu_up', 4: 'cu_cp'}
        return layer_map.get(file_type, 'unknown')
    
    def _route_to_sqlite(self, file_type: int, cell_id: str) -> str:
        is_lte = (int(cell_id) == 1)
        if file_type in [0, 3]: return "lte_cu_up" if is_lte else "gnb_cu_up"
        elif file_type in [1, 4]: return "lte_cu_cp" if is_lte else "gnb_cu_cp"
        elif file_type == 2: return "du"
        return None

    def on_modified(self, event):
        super().on_modified(event)
        
        lock.acquire()
        try:
            filename = os.path.basename(event.src_path)
            
            # 파일 초기화 감지 시 북마크 리셋
            current_size = os.path.getsize(event.src_path)
            if filename in self.file_positions and current_size < self.file_positions[filename]:
                self.file_positions[filename] = 0
                if filename in self.file_headers:
                    del self.file_headers[filename]

            lines_to_process = []
            with open(event.src_path, 'r') as f:
                if filename not in self.file_headers:
                    header_line = f.readline()
                    if not header_line or not header_line.endswith('\n'):
                        return 
                    self.file_headers[filename] = header_line.strip().split(',')
                    self.file_positions[filename] = f.tell()

                f.seek(self.file_positions[filename])
                
                while True:
                    last_pos = f.tell()
                    line = f.readline()
                    
                    if not line:
                        break
                    if not line.endswith('\n'):
                        f.seek(last_pos) 
                        break
                        
                    lines_to_process.append(line)
                    self.file_positions[filename] = f.tell()

            if not lines_to_process:
                return

            reader = csv.DictReader(lines_to_process, fieldnames=self.file_headers[filename])

            try:
                if filename == 'ue_positions.txt':
                    self._save_ue_positions(reader)
                    return
                
                if filename == 'bsState.txt':
                    self._save_bs_state(reader)
                    return
                
                sqlite_batches = { "lte_cu_cp": [], "gnb_cu_cp": [], "lte_cu_up": [], "gnb_cu_up": [], "du": [] }
                points_batch = []

                for row in reader:
                    timestamp = float(row['timestamp'])
                    ue_imsi = int(row['ueImsiComplete'])
                    cell_id = filename.split('-')[-1].replace('.txt', '')
                    file_type = self._get_file_type(filename)
                    layer = self._determine_layer(file_type)
                    
                    current_neighbor_cell = None
                    
                    for column_name in reader.fieldnames:
                        # WO-06: 식별자 컬럼 저장 스킵
                        if column_name in SKIP_COLUMNS: continue
                        if row[column_name] == '': continue
                        
                        value = float(row[column_name])
                        metric_name, metric_type = self._parse_metric_name(column_name)
                        
                        if 'pdcp_delay' in metric_name or 'PdcpSduDelayDl' in column_name:
                            value = value * 0.1
                        
                        if 'neighbor_cell_id' in metric_name or 'L3 neigh Id' in column_name:
                            current_neighbor_cell = str(int(value))
                        
                        # WO-03: L1M.RS-SINR.Bin* (UEID 없는 버전)은 셀 레벨 히스토그램으로 명시 처리
                        is_rs_sinr_cell = ('L1M.RS-SINR' in column_name and 'UEID' not in column_name)
                        is_cell_metric_flag = is_rs_sinr_cell or (
                            'UEID' not in column_name and 
                            'L3' not in column_name and 
                            'Sinr' not in column_name and 
                            'SINR' not in column_name
                        )
                        
                        point = self._create_improved_point(
                            metric_name=metric_name,
                            metric_type=metric_type,
                            value=value,
                            timestamp=timestamp,
                            ue_id=str(ue_imsi),
                            cell_id=cell_id,
                            neighbor_cell_id=current_neighbor_cell if 'neighbor' in metric_name else None,
                            layer=layer,
                            is_cell_metric=is_cell_metric_flag
                        )
                        points_batch.append(point)
                    
                    target_table = self._route_to_sqlite(file_type, cell_id)
                    if target_table:
                        # WO-07: 측정값(식별자 제외)이 하나라도 있는 경우만 SQLite에 삽입
                        has_data = any(
                            row.get(col, "") != ""
                            for col in reader.fieldnames
                            if col not in SKIP_COLUMNS
                        )
                        if has_data:
                            timestamp_ns = int(timestamp * 1000000)
                            metrics_json = json.dumps(row)
                            sqlite_batches[target_table].append((CURRENT_EPISODE_ID, timestamp_ns, ue_imsi, int(cell_id), metrics_json))

                if points_batch:
                    self.client.write_points(points_batch, time_precision='n')
                    print(f"✓ {len(points_batch)}개 메트릭 저장 완료 ({filename})")
                
                conn = sqlite3.connect("rl_state.db")
                cursor = conn.cursor()
                for table_name, data_list in sqlite_batches.items():
                    if data_list:
                        cursor.executemany(f'''
                            INSERT INTO {table_name} (episode_id, timestamp, ue_id, cell_id, metrics)
                            VALUES (?, ?, ?, ?, ?)
                        ''', data_list)
                conn.commit()
                conn.close()

            except Exception as e:
                print(f"⚠ 데이터 파싱 중 에러 발생 ({filename}): {e}")

        finally:
            lock.release()

    def _create_improved_point(self, metric_name, metric_type, value, timestamp, ue_id=None, cell_id=None, neighbor_cell_id=None, layer=None, is_cell_metric=False):
        tags = {'metric_type': metric_type}
        if is_cell_metric:
            tags['cell_id'] = cell_id
            tags['scope'] = 'cell'
        else:
            tags['ue_id'] = ue_id
            tags['cell_id'] = cell_id
            tags['scope'] = 'ue'
            if layer: tags['layer'] = layer
        if neighbor_cell_id: tags['neighbor_cell_id'] = neighbor_cell_id
        
        return {
            "measurement": metric_name,
            "tags": tags,
            "time": int(timestamp * 1000000), 
            "fields": {"value": value}
        }

    def _save_ue_positions(self, reader: csv.DictReader):
        influx_points = []
        sqlite_batch = []
        
        for row in reader:
            if not row.get('timestamp') or not row.get('ueImsiComplete'):
                continue
            try:
                sim_ts = float(row['timestamp']) 
                
                # WO-05: Unix ms 단위이므로 on_modified()와 동일하게 ns 변환
                ts_ns = int(sim_ts * 1000000)
                
                ue = int(row['ueImsiComplete'])
                x = float(row['position_x'])
                y = float(row['position_y'])
                
                influx_points.append({
                    "measurement": "ue_position",
                    "tags": {"ue_id": str(ue), "metric_type": "location"},
                    "time": ts_ns,
                    "fields": {"x": x, "y": y}
                })
                sqlite_batch.append((CURRENT_EPISODE_ID, ts_ns, ue, x, y))
            except Exception:
                continue
        
        if influx_points:
            self.client.write_points(influx_points, time_precision='n')
        
        if sqlite_batch:
            conn = sqlite3.connect("rl_state.db")
            cursor = conn.cursor()
            cursor.executemany('''
                INSERT INTO ue_positions (episode_id, timestamp, ue_id, x, y)
                VALUES (?, ?, ?, ?, ?)
            ''', sqlite_batch)
            conn.commit()
            conn.close()

    def _save_bs_state(self, reader: csv.DictReader):
        influx_points = []
        sqlite_batch = []
        for row in reader:
            try:
                timestamp = float(row['timestamp'])
                timestamp_ns = int(timestamp * 1000000) 
                cell_id = int(row.get('cellId', row.get('cell_id', 0)))
                is_active = int(row.get('isActive', row.get('is_active', 0)))
                
                influx_points.append({
                    "measurement": "bs_state",
                    "tags": {"cell_id": str(cell_id), "metric_type": "control"},
                    "time": timestamp_ns,
                    "fields": {"is_active": is_active}
                })
                
                metrics_json = json.dumps({'isActive': is_active})
                sqlite_batch.append((CURRENT_EPISODE_ID, timestamp_ns, None, cell_id, metrics_json))
            except Exception:
                continue
        
        if influx_points:
            self.client.write_points(influx_points, time_precision='n')
        
        if sqlite_batch:
            conn = sqlite3.connect("rl_state.db")
            cursor = conn.cursor()
            cursor.executemany('''
                INSERT INTO bsState (episode_id, timestamp, ue_id, cell_id, metrics)
                VALUES (?, ?, ?, ?, ?)
            ''', sqlite_batch)
            conn.commit()
            conn.close()

    def _get_file_type(self, filename: str) -> int:
        if re.search(r'cu-up-cell-[2-5]\.txt', filename): return 0
        elif re.search(r'cu-cp-cell-[2-5]\.txt', filename): return 1
        elif re.search(r'du-cell-[2-5]\.txt', filename): return 2
        elif re.search(r'cu-up-cell-1\.txt', filename): return 3
        elif re.search(r'cu-cp-cell-1\.txt', filename): return 4
        return -1

if __name__ == "__main__":
    directory = os.path.join(home_dir, "nsoran_LLM_mon_ns3")
    
    try:
        ImprovedSimWatcher.client.ping()
        print("✓ InfluxDB 연결 성공")
    except Exception as e:
        print(f"⚠ InfluxDB 연결 실패: {e}")

    event_handler = ImprovedSimWatcher(directory)
    observer = Observer()
    observer.schedule(event_handler, directory, recursive=False)
    observer.start()
    
    print("\n" + "="*60)
    print("듀얼 DB 데이터 저장 시작 (InfluxDB + SQLite)")
    print("="*60 + "\n")

    try:
        while True: time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
        print("\n✓ 시스템 종료")
    observer.join()
import csv
from typing import Dict, List, Set, Tuple
import numpy as np
from watchdog.events import PatternMatchingEventHandler
from watchdog.observers import Observer
import threading
import re
import os
import time
from influxdb import InfluxDBClient

lock = threading.Lock()


class SimWatcher(PatternMatchingEventHandler):
    #어떤 파일을 감시할건지 지정, *은 모든 이름에 매칭
    patterns = ['cu-up-cell-*.txt', 'cu-cp-cell-*.txt', "du-cell-*.txt",  'ue_positions.txt'] 

    #key: (int, int, int) → (timestamp, UE_ID, file_type)  
    #Value: List → 해당 Key와 관련된 측정값 + 파일 번호 
    #목적: 파일에서 읽은 데이터를 임시로 모아놓는 구조
    kpm_map: Dict[Tuple[int, int, int], List] = {}    

    #Key가 중복되면 건너뛰도록 체크: 중복 처리 방지용
    consumed_keys: Set[Tuple[int, int, int]] 

    #InfluxDB 접속 정보
    influx_host = "localhost"
    influx_port = 8086
    influx_user = 'admin'
    influx_password = 'admin'
    db_name = 'influx'

    #InfluxDB 클라이언트 생성
    client = InfluxDBClient(
        host=influx_host,
        port=influx_port,
        username=influx_user,
        password=influx_password,
        database=db_name)
    
    #DB가 없으면 새로 생성
    client.create_database(db_name)

    def __init__(self, directory):
        PatternMatchingEventHandler.__init__(self, patterns=self.patterns, #patterns=self.patterns → 지정된 패턴만 감시
                                             ignore_patterns=[], #ignore_patterns=[] → 무시할 패턴 없음
                                             ignore_directories=True, case_sensitive=False) #ignore_directories=True → 디렉토리 이벤트(폴더 관련)는 무시 , #case_sensitive=False → 대소문자 구분 없음
        self.consumed_keys = set() #이미 처리한 키 초기화 → 나중에 kpm_map에 데이터를 넣을 때 중복 처리 방지용
        print("Start Watchdog....")

    def on_created(self, event): #파일 생성 이벤트 함수 
        super().on_created(event) #super(). : 부모 클래스에서 정의한 파일 생성 이벤트 처리 기능 상속

    def on_modified(self, event): #파일 변경 이벤트 함수 
        super().on_modified(event) #상속 + 추가 로직(파일 읽기, 데이터 파싱, 조건별 처리, InfluxDB 전송 등) 수행

        lock.acquire() #lock.acquire() try: ... finally: lock.release() → 여러 파일 이벤트가 동시에 접근할 수 있기 때문에 lock으로 동기화 : 한 번에 한 스레드만 데이터를 처리하도록 안전장치

        try:
            with open(event.src_path, 'r') as file: #이벤트가 발생한 파일을 읽기 모드로 오픈
                if os.path.basename(file.name) == 'ue_positions.txt': #만약 파일이 ue_positions.txt면 별도의 함수(_send_positions_to_influx)로 처리
                    reader = csv.DictReader(file)
                    self._send_positions_to_influx(reader)
                    return
                
                
                reader = csv.DictReader(file)
                for row in reader:
                    timestamp = float(row['timestamp'])     #timestamp → 이벤트 시간
                    ue_imsi = int(row['ueImsiComplete'])    #ue_imsi → UE 고유 ID
                    ue = row['ueImsiComplete']              #ue → UE 문자열 ID
                    Fnames = file.name.replace('.txt', '')  
                    Fnames = Fnames.split('-')
                    cellid = Fnames[-1]                     #cellid → 파일 이름에서 마지막 숫자를 가져옴 (cu-up-cell-3.txt → 3)
                    
                    #파일 유형(file_type)**에 따라 숫자를 지정:
                    if re.search('cu-up-cell-[2-5].txt', file.name): #0 → cu-up-cell-2~5
                        key = (timestamp, ue_imsi, 0)
                    if re.search('cu-cp-cell-[2-5].txt', file.name): #1 → cu-cp-cell-2~5
                        key = (timestamp, ue_imsi, 1)
                    if re.search('du-cell-[2-5].txt', file.name):    #2 → du-cell-2~5
                        key = (timestamp, ue_imsi, 2)
                    if re.search('cu-up-cell-1.txt', file.name):     #3 → cu-up-cell-1
                        key = (timestamp, ue_imsi, 3)  # to see data for eNB cell
                    if re.search('cu-cp-cell-1.txt', file.name):     #4 → cu-cp-cell-1
                        key = (timestamp, ue_imsi, 4)  # same here 

                    if key not in self.consumed_keys: #이미 처리된 Key인지 consumed_keys로 확인
                        if key not in self.kpm_map:   #처음 보는 Key면 kpm_map[key] 초기화 → 리스트 준비
                            self.kpm_map[key] = []

                        fields = list()
                        #각 열(column) 값을 순차적으로 kpm_map[key]에 저장
                        for column_name in reader.fieldnames:
                            if row[column_name] == '': #공백 값은 무시
                                continue
                            self.kpm_map[key].append(float(row[column_name]))
                            fields.append(column_name) # column_name : insert

                        regex = re.search(r"\w*-(\d+)\.txt", file.name) #파일 이름에서 ID 숫자를 추출 (cu-up-cell-3.txt → 3)
                        fields.append('file_id_number')
                        self.kpm_map[key].append(regex.group(1))  #리스트 마지막에 추가 → 나중에 데이터 구분용

                        self.consumed_keys.add(key) #처리 완료된 Key를 consumed_keys에 추가 → 중복 방지
                        print("Write the recived data at xAPP to Influx DB")
                        self._send_to_influxDB(ue=ue, serv_cellid = cellid, values=self.kpm_map[key], fields=fields, file_type=key[2]) #준비된 Key의 값 리스트와 필드 이름을 InfluxDB에 전송 → _send_to_influxDB가 실제 Line Protocol 변환 후 DB에 저장
        finally:
            lock.release() 

    def on_closed(self, event):
        super().on_closed(event)

    def _send_to_influxDB(self, ue: int, serv_cellid: int, values: List, fields: List, file_type: int):   
        # ue: UE(사용자 장치) ID, serv_cellid: 서비스 셀 ID (파일 이름에서 가져옴), values: kpm_map[key]의 값 리스트 (측정값 + 파일 번호), fields: 각 값에 대응하는 필드 이름 리스트, file_type: 파일 종류 (0~4)
       
        timestamp = int(values[0] * (pow(10, 6)))  # convert timestamp in nanoseconds (InfluxDB)

        i = 0
        influx_points = [] #InfluxDB에 전송할 데이터 포인트 목록을 담기 위한 리스트
        cellId = '0'
        # 한줄씩 처리 ==> UE_ID,

        for field in fields: # fields 리스트에서 하나씩 처리 , field = CSV Column 이름
            stat = field # field Name
                if field == 'file_id_number': #'file_id_number'는 실제 측정값이 아니므로(데이터 구분 용도) 건너뜀
                    continue

            # PDCP 계층 지연(latency) -단위 변환 필요 (0.1 단위로 변환)
            if field == 'DRB.PdcpSduDelayDl.UEID (pdcpLatency)': 
                values[i] = values[i] * pow(10, -1)

            # UETrace
            # SINR 처리 : SINR_cell_a_ue_b, Serv_SINR_cell_a_ue_b
            ### L3 serving SINR,L3 neigh SINR #
            # 3GPP-SINR 처리 : 3GPP_SINR_cell_a_ue_b, Serv_3GPP_SINR_cell_a_ue_b
            ### L3 serving SINR 3gpp ,L3 neigh SINR 3gpp # (convertedSinr)
            # Serving Cell ID UE :Serv_Cellid_ue_b
            ### L3 serving Id(m_cellId)

            # Cell Trace
            # numActive UEs
            
            servecell = False
            if 'L3' in field and 'cellId' in field:
                cellId = values[i]

            if 'L3 serving Id(m_cellId)' in field: #L3 serving Id(m_cellId) → UE가 연결된 주 셀 ID  : DB에서는 "Serv_Cellid_ue_" + UE_ID로 기록
                stat = 'Serv_Cellid_ue_'

            elif 'L3 serving SINR' in field and '3gpp' not in field: #L3 serving SINR: UE가 연결된 주 셀의 SINR
                #stat = stat + '_cell_' + str(int(cellId))
                stat = 'SINR_cell_' + str(int(cellId))
                stat_serv = 'Serv_SINR_cell_' + str(int(cellId))
                servecell = True

            elif 'L3 neigh SINR' in field and '3gpp' not in field: #L3 neigh SINR: UE 주변 셀의 SINR
                stat = 'SINR_cell_' + str(int(cellId))

            elif 'L3 serving SINR 3gpp' in field: #L3 serving SINR + "3gpp": UE가 연결된 주 셀의 표준 변환 SINR
                # stat = stat + '_cell_' + str(int(cellId))
                stat = '3GPP_SINR_cell_' + str(int(cellId))
                stat_serv = '3GPP_Serv_SINR_cell_' + str(int(cellId))
                servecell = True

            elif 'L3 neigh SINR 3gpp' in field: #L3 neigh SINR + "3gpp" : UE 주변 셀의 표준 변환 SINR
                stat = '3GPP_SINR_cell_' + str(int(cellId))

            if 'UEID' not in field and 'L3' not in field: 
                # Cell num
                stat = field + '_cell_' + serv_cellid #serv_cellid = 해당 셀 번호(파일 이름에서 추출)
                stat = stat.replace(' ', '')
                influx_point = {
                    "measurement": stat, #DB에 기록되는 단위: measurement = KPI 이름 + 셀 번호
                    "tags": {
                        'timestamp': timestamp #timestamp는 태그로 기록
                    },
                    "fields": {
                        "value": values[i] #필드 값 = 해당 KPI 값   
                    }
                }
                influx_points.append(influx_point)
                i += 1
                continue 

            stat = stat + '_ue_' + ue #UE 정보가 붙은 measurement 이름 만들기

            #파일 종류에 따라 suffix 붙이기(_up or _cp or _du)
            if file_type == 0 or file_type == 3:
                stat += '_up'
            if file_type == 1 or file_type == 4:
                stat += '_cp'
            if file_type == 2:
                stat += '_du'
            stat = stat.replace(' ', '') #공백 제거
            print(stat)

            influx_point = {
                "measurement": stat, #고유 KPI 이름
                "tags": { #tags = { "timestamp": … } (검색용 태그)
                    'timestamp': timestamp
                },
                "fields": { #fields = 실제 값   
                    "value": values[i]
                }
            }

            influx_points.append(influx_point)
            if servecell:
                stat_serv = stat_serv + '_ue_' + ue
                if file_type == 0 or file_type == 3:
                    stat_serv += '_up'
                if file_type == 1 or file_type == 4:
                    stat_serv += '_cp'
                if file_type == 2:
                    stat_serv += '_du'
                stat_serv = stat_serv.replace(' ', '')
                influx_point = {
                    "measurement": stat_serv,
                    "tags": {
                        'timestamp': timestamp
                    },
                    "fields": {
                        "value": values[i]
                    }
                }
                influx_points.append(influx_point)

            i += 1

        # --- [추가된 부분] debug_influx.csv 파일에 로그 저장 ---
        csv_file = "debug_influx.csv"
        file_exists = os.path.isfile(csv_file)
        with open(csv_file, "a", newline="") as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow(["measurement", "timestamp", "value"])  # 헤더 추가
            for p in influx_points:
                writer.writerow([p["measurement"], p["tags"]["timestamp"], p["fields"]["value"]])
        # ------------------------------------------------------

        # pipe.send()
        self.client.write_points(influx_points)

    def _send_positions_to_influx(self, reader: csv.DictReader):
        points = []
        for row in reader:
            # 헤더는 정확히: timestamp, ueImsiComplete, position_x, position_y
            if not row.get('timestamp') or not row.get('ueImsiComplete'):
                continue
            try:
                ts = float(row['timestamp'])           # ns-3에서 seconds로 찍었으면 float seconds
                ue = str(row['ueImsiComplete']).strip()
                x = float(row['position_x'])
                y = float(row['position_y'])
            except Exception:
                continue  # 파싱 실패한 라인 스킵

            points.append({
                "measurement": "UE_Position",
                "tags": {
                    "ue": ue
                },
                # InfluxDB 1.x: time 필드 + time_precision='n' 로 ns 단위 기록
                "time": int(ts * 1e9),
                "fields": {
                    "x": x,
                    "y": y
                }
            })

        if points:
            # ns 단위
            self.client.write_points(points, time_precision='n')
            print(f"Wrote {len(points)} UE positions to InfluxDB")

            # --- [추가된 부분] debug_influx.csv 파일에 로그 저장 ---
            csv_file = "debug_influx.csv"
            file_exists = os.path.isfile(csv_file)
            with open(csv_file, "a", newline="") as f:
                writer = csv.writer(f)
                if not file_exists:
                    writer.writerow(["measurement", "timestamp", "value"])  # 헤더 추가
                
                # 각 위치 포인트를 x와 y 두 줄로 나누어 저장
                for p in points:
                    # x 좌표 저장
                    writer.writerow([f"{p['measurement']}_x_ue_{p['tags']['ue']}", p["time"], p["fields"]["x"]])
                    # y 좌표 저장
                    writer.writerow([f"{p['measurement']}_y_ue_{p['tags']['ue']}", p["time"], p["fields"]["y"]])
            # ---------------------------------------------------------
        
        
if __name__ == "__main__":
    directory = '/home/olocr/nsoran_LLM_mon_ns3/'
    event_handler = SimWatcher(directory)
    observer = Observer()
    observer.schedule(event_handler, directory, recursive=False)
    observer.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()

    observer.join()

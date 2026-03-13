from abc import abstractmethod
import fcntl
import selectors
import time
from typing import Any, SupportsFloat
import uuid
import gymnasium as gym
import os
import glob
import csv
from posix_ipc import Semaphore, O_CREAT, BusyError
from .action_controller import ActionController
from .datalake import SQLiteDatabaseAPI
from importlib.machinery import SourceFileLoader
import types
import subprocess
import sem

# --- 새로 추가된 라이브러리 (InfluxDB 및 파싱 용) ---
from influxdb import InfluxDBClient
import re
import json

class NsOranEnv(gym.Env):
    """Base abstract class for a ns-O-RAN enviroment compliant with Gymnasium"""
    metadata = {'render_modes': ['ansi']}
    ns3_path: str
    scenario : str  
    scenario_configuration: dict
    output_folder: str
    optimized : bool
    skip_configuration : bool
    sim_path : str
    sim_process : subprocess.Popen
    metricsReadySemaphore : Semaphore
    controlSemaphore : Semaphore
    control_header : list
    log_file: str
    control_file: str
    is_open: bool
    action_controller: ActionController
    datalake: SQLiteDatabaseAPI

    # --- InfluxDB 매핑을 위한 변수 추가 ---
    METRIC_MAPPING = {
        'RRC.ConnMean': 'rrc_connection_time',
        'numActiveUes': 'active_ue_count',
        'sameCellSinr 3gpp encoded': 'sinr_serving_3gpp', 
        'sameCellSinr': 'sinr_serving',
        'L3 serving SINR 3gpp': 'sinr_serving_l3_3gpp',
        'L3 serving SINR': 'sinr_serving_l3',
        'L3 neigh SINR 3gpp': 'sinr_neighbor_l3_3gpp',
        'L3 neigh SINR': 'sinr_neighbor_l3',
        'DRB.EstabSucc.5QI.UEID': 'drb_established_count',
        'DRB.RelActNbr.5QI.UEID': 'drb_released_count',
        'DRB.PdcpSduDelayDl.UEID': 'pdcp_delay_downlink_ue',
        'DRB.PdcpSduDelayDl': 'pdcp_delay_downlink',
        'txPdcpPduBytesLteRlc': 'pdcp_tx_bytes_lte_rlc',
        'rxPdcpPduBytesLteRlc': 'pdcp_rx_bytes_lte_rlc', 
        'txPdcpPduLteRlc': 'pdcp_tx_count',
        'rxPdcpPduLteRlc': 'pdcp_rx_count',
        'eNB id': 'enb_id',
        'L3 serving Id': 'serving_cell_id',
        'L3 neigh Id': 'neighbor_cell_id',
    }

    SKIP_COLUMNS = {
        "timestamp", "ueImsiComplete", 
        "plmId", "nrCellId", "qci",    
        "eNB id",                      
        "UE (imsi)"                    
    }

    def __init__(self, render_mode:str=None, ns3_path:str=None, scenario:str=None, scenario_configuration:dict=None, output_folder:str=None,
                 optimized:bool=True, skip_configuration:bool=False, control_header: list = [], log_file: str = '', control_file: str = ''):
        """Initialize environment"""
        if render_mode and render_mode not in self.metadata['render_modes']:
            raise ValueError(f'{render_mode} is not a valid render mode. Values accepted are: {self.metadata["render_modes"]}')
        self.render_mode = render_mode

        self.ns3_path = ns3_path
        self.scenario = scenario            
        self.scenario_configuration = {k: v[0] for k, v in scenario_configuration.items() if v}
        self.output_folder = output_folder
        self.optimized = optimized
        self.skip_configuration = skip_configuration
        self.control_header = control_header
        self.log_file = log_file
        self.control_file = control_file

        self.is_open = False
        self.return_info = False

        self.setup_sim()
    
    def setup_sim(self):
        if self.optimized:
            library_path = "%s:%s" % (
                os.path.join(self.ns3_path, 'build/optimized'),
                os.path.join(self.ns3_path, 'build/optimized/lib'))
        else:
            library_path = "%s:%s" % (
                os.path.join(self.ns3_path, 'build/'),
                os.path.join(self.ns3_path, 'build/lib'))
        
        self.environment = {
            'LD_LIBRARY_PATH': library_path,
            'DYLD_LIBRARY_PATH': library_path}
        
        self.configure_and_build_ns3()

        if os.path.exists(os.path.join(self.ns3_path, "ns3")):
            build_status_fname = ".lock-ns3_%s_build" % os.sys.platform
            build_status_path = os.path.join(self.ns3_path, build_status_fname)
        else:
            build_status_fname = "build.py"
            if self.optimized:
                build_status_path = os.path.join(self.ns3_path, 'build/optimized/build-status.py')
            else:
                build_status_path = os.path.join(self.ns3_path, 'build/build-status.py')

        loader = SourceFileLoader(build_status_fname, build_status_path)
        mod = types.ModuleType(loader.name)
        loader.exec_module(mod)
        
        matches = [{'name': program,
                    'path': os.path.abspath(os.path.join(self.ns3_path, program))} for
                   program in mod.ns3_runnable_programs if self.scenario in program]

        if not matches:
            raise ValueError(f"Cannot find {self.scenario} script")

        match_percentages = map(lambda x: {'name': x['name'],
                                           'path': x['path'],
                                           'percentage': len(self.scenario)/len(x['name'])}, matches)

        self.script_executable = max(match_percentages, key=lambda x: x['percentage'])['path']

        if "scratch" in self.script_executable and not os.path.exists(os.path.join(self.ns3_path, "ns3")):
            path_with_subdir = self.script_executable.split("/scratch/")[-1]
            if "/" in path_with_subdir:  
                executable_subpath = "%s/%s" % (self.scenario, self.scenario)
            else:  
                executable_subpath = self.scenario

            if self.optimized:
                self.script_executable = os.path.abspath(os.path.join(self.ns3_path, "build/optimized/scratch", executable_subpath))
            else:
                self.script_executable = os.path.abspath(os.path.join(self.ns3_path, "build/scratch", executable_subpath))

    def configure_and_build_ns3(self):
        build_program = "./ns3" if os.path.exists(os.path.join(self.ns3_path, "ns3")) else "./waf"

        if not self.skip_configuration:
            configuration_command = ['python3', build_program, 'configure',
                                     '--enable-examples', '--disable-gtk', '--disable-werror']
            if self.optimized:
                configuration_command += ['--build-profile=optimized', '--out=build/optimized']
            subprocess.run(configuration_command, cwd=self.ns3_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True)

        j_argument = ['-j', str(os.cpu_count())] 
        subprocess.run(['python3', build_program] + j_argument + ['build'],
                       cwd=self.ns3_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True)
        
    def start_sim(self):
        if self.is_open:
            raise ValueError('The environment is open and a new start_sim has been called.')
   
        self.is_open = True
        parameters = self.scenario_configuration
        
        self.sim_result = { 'params': {}, 'meta': {} }
        self.sim_result['params'].update(parameters)

        command = [self.script_executable] + [f'--{param}={value}' for param, value in parameters.items()]
        
        sim_uuid = str(uuid.uuid4())
        self.sim_result['meta']['id'] = sim_uuid
        self.sim_path = os.path.join(self.output_folder, self.sim_result['meta']['id'])
        os.makedirs(self.sim_path)

        if not self.log_file: raise ValueError('Missing the log file path.')
        if not self.control_file: raise ValueError('Missing the control file path.')
        if not self.control_header: raise ValueError('Missing the list of values to perform control.')

        self.action_controller = ActionController(self.sim_path, self.log_file, self.control_file, self.control_header)
        self.datalake = SQLiteDatabaseAPI(self.sim_path, num_ues_gnb=self.sim_result['params']['ues'], debug=False)
        
        # --- InfluxDB 클라이언트 연결 추가 ---
        self.influx_client = InfluxDBClient(host='localhost', port=8086, username='admin', password='admin', database='influx')
        self.influx_client.create_database('influx')
        
        self._init_datalake_usecase()

        nameMetricsReadySemaphore = "/sem_metrics_" + self.sim_path.split('/')[-1]
        nameControlSemaphore = "/sem_control_" + self.sim_path.split('/')[-1]
        self.metricsReadySemaphore = Semaphore(nameMetricsReadySemaphore, O_CREAT, mode=0o660, initial_value=0)
        self.controlSemaphore = Semaphore(nameControlSemaphore, O_CREAT, mode=0o660, initial_value=0)
        self.last_timestamp = 0
        
        self.sim_result['meta']['start_time'] = time.time()
        self.sim_process = subprocess.Popen(command, cwd=self.sim_path, env=self.environment,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        self.selector = selectors.DefaultSelector()
        self._set_nonblocking(self.sim_process.stdout)
        self._set_nonblocking(self.sim_process.stderr)
        self.selector.register(self.sim_process.stdout, selectors.EVENT_READ)
        self.selector.register(self.sim_process.stderr, selectors.EVENT_READ)

    @staticmethod
    def _set_nonblocking(fileobj):
        fd = fileobj.fileno()
        flags = fcntl.fcntl(fd, fcntl.F_GETFL)
        fcntl.fcntl(fd, fcntl.F_SETFL, flags | os.O_NONBLOCK)
        
    def read_streams(self):
        events = self.selector.select(timeout=0)  
        stdout_file_path = os.path.join(self.sim_path, 'stdout')
        stderr_file_path = os.path.join(self.sim_path, 'stderr')
        
        with open(stdout_file_path, 'w+') as stdout_file, open(stderr_file_path, 'w+') as stderr_file:
            for key, _ in events:
                data = key.fileobj.read()
                if not data: continue               
                if key.fileobj is self.sim_process.stdout:
                    stdout_file.write(data.strip())
                elif key.fileobj is self.sim_process.stderr:
                    stderr_file.write(data.strip())
    
    def is_simulation_over(self) -> bool:
        self.read_streams()
        if self.sim_process.poll() is None:
            return False

        self.read_streams()
        end = time.time() 
        return_code = self.sim_process.returncode

        if return_code != 0:
            self.terminated = False
            self.truncated = True
            stdout_file_path = os.path.join(self.sim_path, 'stdout')
            stderr_file_path = os.path.join(self.sim_path, 'stderr')

            with open(stdout_file_path, 'r') as stdout_file, open(stderr_file_path, 'r') as stderr_file:
                complete_command = sem.utils.get_command_from_result(self.scenario, self.sim_result)
                complete_command_debug = sem.utils.get_command_from_result(self.scenario, self.sim_result, debug=True)
                error_message = (f'\nSimulation exited with an error.\nStderr: {stderr_file.read()}\n'
                                    f'Stdout: {stdout_file.read()}\nUse this command to reproduce:\n{complete_command}\n'
                                    f'Debug with gdb:\n{complete_command_debug}')
                print(error_message) 
        else:
            self.terminated = True
            self.truncated = True

        self.sim_result['meta']['elapsed_time'] = end - self.sim_result['meta']['start_time'] 
        self.sim_result['meta']['exitcode'] = return_code
        return True

    def reset(self, *, seed: int | None = None, options: dict[str, Any] | None = None):
        super().reset(seed=seed)
        self.close()
        self.start_sim()
        if options:
            self.return_info = options.get('return_info', False)
        else:
            self.return_info = False
            
        self._wait_data_availability(timeout=5)
        self._fill_datalake()
        
        self.terminated = False
        self.truncated = False

        return (self._get_obs(), self.render()) if self.return_info else (self._get_obs(), {})

    def _wait_data_availability(self, timeout: int = 10):
        is_still_active = True
        while is_still_active:
            try:
                self.metricsReadySemaphore.acquire(timeout=timeout)
                break
            except BusyError: 
                is_still_active = not self.is_simulation_over()

    def step(self, action: object) -> tuple[object, SupportsFloat, bool, bool, dict[str, Any]]:
        if not self.is_simulation_over():
            actions = self._compute_action(action)
            self.action_controller.create_control_action(self.last_timestamp, actions)
            self.controlSemaphore.release()
            
            self._wait_data_availability()            
            self._fill_datalake()
        
        if self.return_info:
            return_tuple = (self._get_obs(), self._compute_reward(), self.terminated, self.truncated, self.render()) 
        else:
            return_tuple = (self._get_obs(), self._compute_reward(), self.terminated, self.truncated, {})
        return return_tuple

    # --- InfluxDB 데이터 변환용 Helper 함수들 ---
    def _parse_metric_name(self, field_name: str):
        clean_name = re.sub(r'\([^)]*\)', '', field_name).strip()
        for old_name in sorted(self.METRIC_MAPPING, key=len, reverse=True):
            if old_name in field_name:
                new_name = self.METRIC_MAPPING[old_name]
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

    def _create_improved_point(self, metric_name, metric_type, value, timestamp, ue_id=None, cell_id=None, neighbor_cell_id=None, layer=None, is_cell_metric=False):
        tags = {'metric_type': metric_type}
        if is_cell_metric:
            tags['cell_id'] = str(cell_id)
            tags['scope'] = 'cell'
        else:
            tags['ue_id'] = str(ue_id)
            tags['cell_id'] = str(cell_id)
            tags['scope'] = 'ue'
            if layer: tags['layer'] = layer
        if neighbor_cell_id: tags['neighbor_cell_id'] = str(neighbor_cell_id)
        
        return {
            "measurement": metric_name,
            "tags": tags,
            "time": int(timestamp * 1000000), 
            "fields": {"value": float(value)}
        }

    # --- 기존 _fill_datalake 로직에 InfluxDB 전송 추가 ---
    def _fill_datalake(self):
        """Helper function that collects from the csv files the latest kpms and uploads them in the Datalake and InfluxDB"""
        self.datalake.acquire_connection()
        influx_points = [] 

        # 1. CU-UP 처리
        for file_path in glob.glob(os.path.join(self.sim_path, 'cu-up-cell-*.txt')):
            with open(file_path, 'r') as csvfile:
                for row in csv.DictReader(csvfile):
                    timestamp = int(float(row['timestamp']))
                    if timestamp >= self.last_timestamp:
                        cellId = self.datalake.extract_cellId(file_path)
                        row['cellId'] = cellId
                        if cellId == 1:
                            self.datalake.insert_lte_cu_up(row)
                        else:
                            self.datalake.insert_gnb_cu_up(row)
                        self.last_timestamp = timestamp
                        
                        ue_imsi = int(float(row.get('ueImsiComplete', 0)))
                        for col_name, val in row.items():
                            if col_name in self.SKIP_COLUMNS or val == '': continue
                            metric_name, metric_type = self._parse_metric_name(col_name)
                            value = float(val)
                            if 'pdcp_delay' in metric_name or 'PdcpSduDelayDl' in col_name: value *= 0.1
                            
                            is_cell_metric = ('UEID' not in col_name and 'L3' not in col_name and 'Sinr' not in col_name and 'SINR' not in col_name)
                            influx_points.append(self._create_improved_point(metric_name, metric_type, value, timestamp, ue_imsi, cellId, None, 'cu_up', is_cell_metric))

        # 2. CU-CP 처리
        for file_path in glob.glob(os.path.join(self.sim_path, 'cu-cp-cell-*.txt')):            
            with open(file_path, 'r') as csvfile:
                for row in csv.DictReader(csvfile):
                    timestamp = int(float(row['timestamp']))
                    if timestamp >= self.last_timestamp:
                        cellId = self.datalake.extract_cellId(file_path)
                        row['cellId'] = cellId
                        if cellId == 1:
                            self.datalake.insert_lte_cu_cp(row)
                        else:
                            self.datalake.insert_gnb_cu_cp(row)
                        self.last_timestamp = timestamp
                        
                        ue_imsi = int(float(row.get('ueImsiComplete', 0)))
                        current_neighbor_cell = None
                        for col_name, val in row.items():
                            if col_name in self.SKIP_COLUMNS or val == '': continue
                            metric_name, metric_type = self._parse_metric_name(col_name)
                            value = float(val)
                            
                            if 'neighbor_cell_id' in metric_name or 'L3 neigh Id' in col_name:
                                current_neighbor_cell = str(int(value))
                                
                            is_cell_metric = ('UEID' not in col_name and 'L3' not in col_name and 'Sinr' not in col_name and 'SINR' not in col_name)
                            influx_points.append(self._create_improved_point(metric_name, metric_type, value, timestamp, ue_imsi, cellId, current_neighbor_cell, 'cu_cp', is_cell_metric))

        # 3. DU 처리
        for file_path in glob.glob(os.path.join(self.sim_path, 'du-cell-*.txt')):     
            with open(file_path, 'r') as csvfile:
                for row in csv.DictReader(csvfile):
                    timestamp = int(float(row['timestamp']))
                    if timestamp >= self.last_timestamp:
                        self.datalake.insert_du(row)
                        self.last_timestamp = timestamp
                        
                        cellId = row.get('nrCellId', self.datalake.extract_cellId(file_path))
                        ue_imsi = int(float(row.get('ueImsiComplete', 0)))
                        for col_name, val in row.items():
                            if col_name in self.SKIP_COLUMNS or val == '': continue
                            metric_name, metric_type = self._parse_metric_name(col_name)
                            is_cell_metric = ('L1M.RS-SINR' in col_name and 'UEID' not in col_name) or ('UEID' not in col_name and 'L3' not in col_name and 'Sinr' not in col_name and 'SINR' not in col_name)
                            influx_points.append(self._create_improved_point(metric_name, metric_type, float(val), timestamp, ue_imsi, cellId, None, 'du', is_cell_metric))

        # 4. UE Position 처리
        for file_path in glob.glob(os.path.join(self.sim_path, 'ue_positions.txt')):     
            with open(file_path, 'r') as csvfile:
                for row in csv.DictReader(csvfile):
                    if not row.get('timestamp') or not row.get('ueImsiComplete'): continue
                    timestamp = float(row['timestamp'])
                    if timestamp >= self.last_timestamp:
                        influx_points.append({
                            "measurement": "ue_position",
                            "tags": {"ue_id": str(int(row['ueImsiComplete'])), "metric_type": "location"},
                            "time": int(timestamp * 1000000),
                            "fields": {"x": float(row['position_x']), "y": float(row['position_y'])}
                        })
                        
        # 5. BS State 처리 
        for file_path in glob.glob(os.path.join(self.sim_path, 'bsState.txt')):     
            with open(file_path, 'r') as csvfile:
                for row in csv.DictReader(csvfile):
                    if not row.get('timestamp'): continue
                    timestamp = float(row['timestamp'])
                    if timestamp >= self.last_timestamp:
                        cell_id = int(row.get('cellId', row.get('cell_id', 0)))
                        is_active = int(row.get('isActive', row.get('is_active', 0)))
                        influx_points.append({
                            "measurement": "bs_state",
                            "tags": {"cell_id": str(cell_id), "metric_type": "control"},
                            "time": int(timestamp * 1000000),
                            "fields": {"is_active": is_active}
                        })

        if influx_points:
            try:
                self.influx_client.write_points(influx_points, time_precision='n')
            except Exception as e:
                print(f"InfluxDB 전송 실패: {e}")
        
        self._fill_datalake_usecase()
        self.datalake.release_connection()

    @abstractmethod
    def _compute_action(self, action) -> list[tuple]:
        raise NotImplementedError('_compute_action() must be implemented for the specific use case')

    @abstractmethod
    def _get_obs(self) -> list:
        raise NotImplementedError('_get_obs() must be implemented for the specific use case')
    
    @abstractmethod
    def _compute_reward(self):
        raise NotImplementedError('_compute_reward() must be implemented for the specific use case')

    @abstractmethod
    def _init_datalake_usecase(self):
        pass
    
    @abstractmethod
    def _fill_datalake_usecase(self):
        pass

    def _get_info(self):
        return {'isopen': self.is_open, 'results': self.sim_result}
    
    def render(self):
        if self.render_mode == "ansi":
            infos = self._get_info()
            print(infos)
            return infos 
   
    def close(self):
        super().close()
        if self.is_open:
            self.metricsReadySemaphore.release()
            self.sim_process.kill()
            self.controlSemaphore.unlink()
            self.metricsReadySemaphore.unlink()
            self.is_open = False 

    def __del__(self):
        if self.is_open:
            self.close()
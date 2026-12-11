from flask_socketio import SocketIO, emit, Namespace
from datetime import datetime
from utils.FileVersionManager import FileVersionManager
from os import getenv as env
from internationalization.email import labels
from os import getenv as env
from utils.metastore.PipelineCheckpoint import PipelineCheckpoint
from utils.pipeline.Enums import Checkpoint

intl = labels[env('APP_LANG')]

if env('ALLOW_ORIGINS_DOCKER'):
    origins = env('ALLOW_ORIGINS_DOCKER')
else:
    origins = [str(origin).strip() for origin in env('ALLOW_ORIGINS').split(',')]

class PiplineNamespace(Namespace):
    def on_connect(self): pass
    def on_disconnect(self, reason): pass

socketio = SocketIO(cors_allowed_origins=origins,logger=True, engineio_logger=True, async_mode='threading')

socketio.on_namespace(PiplineNamespace('/pipeline'))

class RequestContext:

    step_error = 'pplineError'
    step_success = 'pplineStepSuccess'
    step_start = 'pplineStepStart'
    namespace = '/pipeline'
    ppline_success = 'pplineSuccess'
    ppline_trace = 'pplineTrace'
    FAILED = 'FAILED'

    def __init__(
            self, 
            ppline_name=None, 
            socket_sid=None, 
            file_manager: FileVersionManager = None,
            exec_id = None,
            namespace = None):
        
        # Pipeline related context variables
        self.ppline_path = None
        self.pipeline_lbl = None
        self.pipeline_name = ppline_name
        self.pipeline_execution_id = exec_id

        #self.ppline_files_path = "/home/nakassony/dlt-project/backend/src"
        self.socket_sid = socket_sid
        
        self.exceptions = []
        self.sql_destinations = []
        self.sql_dest = False
        self.user = namespace
        self.transformation = None
        # transformation2 is for handling transformations
        # that does not affect column values but rows 
        # (e.g. deduplication, column drop, etc.)
        self.transformation2 = None
        self.transformation_ui_node_id = None
        self.transformation_type = None
        
        self.file_manager: FileVersionManager = file_manager
        self.action_type = None
        # Flaged true in case the destination is code
        self.is_code_destination = False
        self.is_duck_destination = False
        self.pipeline_action = None
        self.success_emitted = None
        self.transaction_namespace = None

        from node_mapper.TemplateNodeType import TemplateNodeType
        self.first_node: TemplateNodeType = None

        self.connections = None
        self.node_params = None 
        self.diagrm_path = None
        # Flaged true in case the data source is code 
        self.code_source = False
        self.source_type = None
        self.additional_secrets: list = None

        # Bucket source not fields
        self.bucket_source = False
        self.use_s3_auth = False
        self.is_cloud_url = False
        self.has_cloud_bucket_auth = None
        self.pipeline_metadata: PipelineMetadata = PipelineMetadata()
        self.operational_metadata: OperationalPipelineMetadata = OperationalPipelineMetadata()
        self.transaction_trace: dict = {}
        self.start_time = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.%fZ')

    def get_time(self):
        dt = datetime.now()
        return dt.strftime('%Y-%m-%dT%H:%M:%S.%fZ')


    def add_exception(self, type, error):
        """
        Register any likely error from pipeline phase
        """
        self.exceptions.append({type: error})

    def emit_error(self, obj: object = None, error = None, exec_id = None):
        """
        This emit Websocket error message for a
        specific pipeline execution step
        """
        socketio.emit(
            RequestContext.step_error,
            {'componentId': obj.component_id if obj != None else '',
                'sid': self.socket_sid, 'error': error, 'time': self.get_time(), 'exec_id': exec_id },
            #to=self.socket_sid,
            namespace=RequestContext.namespace
        )
        socketio.sleep(0)


    def emit_success(self, obj: object, data):
        """
        This emit Websocket success message for a
        specific pipeline execution step
        """
        socketio.emit(
            RequestContext.step_success,
            {'componentId': obj.component_id,
                'data': data, 'sid': self.socket_sid, 'time': self.get_time()},
            #to=self.socket_sid,
            namespace=RequestContext.namespace
        )
        socketio.sleep(0)


    def emit_success_to_ui_component_by_id(self, obj: object, data, component_id):
        """
        This emit Websocket success message for a
        specific pipeline execution step
        """
        socketio.emit(
            RequestContext.step_success,
            {'componentId': component_id,
                'data': data, 'sid': self.socket_sid, 'time': self.get_time()},
            #to=self.socket_sid,
            namespace=RequestContext.namespace
        )
        socketio.sleep(0)


    def emit_start(self, obj: object, data):
        """
        This emit Websocket success message for a
        specific pipeline execution step
        """
        socketio.emit(
            RequestContext.step_start,
            {'componentId': obj.component_id, 'data': data,
                'sid': self.socket_sid, 'time': self.get_time()},
            #to=self.socket_sid,
            namespace=RequestContext.namespace
        )
        socketio.sleep(0)
        

    def emit_ppsuccess(self, data=True, socked_sid=None, exec_id = None):
        """
        This emit Websocket success message for a
        specific pipeline execution step
        """
        if not self.success_emitted:
            socketio.emit(
                RequestContext.ppline_success,
                {'success': data, 'sid': self.socket_sid, 'time': self.get_time(), 'exec_id': exec_id },
                #to=self.socket_sid,
                namespace=RequestContext.namespace
            )
        self.success_emitted = True
        socketio.sleep(0)


    def emit_ppline_trace_old(self, data, error = False, job = False, warn = False):
        """
        This emit trace to UI so it can be used to print accordingly 
        (e.g. logs)
        """
        socketio.emit(
            RequestContext.ppline_trace,
            { 'data': data, 'sid': self.socket_sid, 'time': self.get_time(), 'error': error, 'job': job, 'warn': warn },
            to=self.socket_sid,
            namespace=RequestContext.namespace
        )
        socketio.sleep(0)


    def emit_ppline_trace(self, data, error=False, job=False, warn=False):
        socketio.emit(
            RequestContext.ppline_trace,
            {'data': data, 'sid': self.socket_sid, 'time': self.get_time(), 'error': error, 'job': job, 'warn': warn},
            #to=self.socket_sid,
            namespace=RequestContext.namespace
        )
        socketio.sleep(0)


    def emit_ppline_job_trace(self, data, error = False):
        """
        This emit trace to UI so it can be used to print accordingly 
        (e.g. logs)
        """
        self.emit_ppline_trace(data,error,True)

    
    def get_dest_details(self, dest_storage):

        if self.pipeline_metadata.stage_storage:
            dest_storage = self.pipeline_metadata.stage_storage.split('_for_')[1]

        return {
            'dest_tables': self.pipeline_metadata.dest_tables, 
            'tables_pks': self.pipeline_metadata.tables_pks, 
            'incr_field': self.pipeline_metadata.incr_field, 
            'dest_storage': dest_storage,
            'dataset_name': self.pipeline_metadata.dest_dw_name,
            'db_src_name': self.pipeline_metadata.db_src_name
        }
    

    def handle_operational_init_checkpoint(self, updt_time = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.%fZ')):

        pipeline = self.pipeline_name
        params = { 
            'start_time': self.start_time, 
            'updt_time': updt_time,
            'namespace': self.transaction_namespace,
            'status': Checkpoint.OPER_INIT,
            'exec_id': self.pipeline_execution_id,
            'storage_path': 'operational',
        }
        PipelineCheckpoint.persist(pipeline, params=params, namespace=self.transaction_namespace, stage_source=None)
    

    def handle_operational_completion_checkpoint(
            self, 
            end_date = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.%fZ'),

            ):

        pipeline = self.pipeline_name
        output_file = self.operational_metadata.output_file
        params = { 
            'start_time': self.start_time, 
            'end_time': end_date, 
            'cp_status': Checkpoint.OPER_COMPLET,
            'exec_id': self.pipeline_execution_id,
            'stage_source': f'%%{output_file}%%' if output_file else ''
        }
        PipelineCheckpoint.update(pipeline, params=params)

        
    def handle_operational_fail_checkpoint(self, end_date = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.%fZ')):

        pipeline = self.pipeline_name
        output_file = self.operational_metadata.output_file
        params = { 
            'start_time': self.start_time, 
            'end_time': end_date, 
            'cp_status': Checkpoint.FAILED,
            'exec_id': self.pipeline_execution_id,
            'stage_source': f'%%{output_file}%%' if output_file else ''
        }
        PipelineCheckpoint.update(pipeline, params=params)

        

    



class PipelineMetadata:

    def __init__(self):
        self.source_type = ''
        self.destination_type = ''
        self.source_secret = ''
        self.destination_secret = ''
        self.destination_config = ''
        self.source_config = ''
        self.referenced_secrets = ''
        # domain_pipeline is used to define the staged data ingestion
        self.domain_pipeline = ''
        self.existing_wd = None
        self.pipline_plan_id = None
        self.original_pipeline_name = None
        self.stage_storage: str = None
        self.dest_dw_name = None
        self.dest_tables = None
        self.tables_pks = None
        # the list of fields for incremental loading per table
        self.incr_field = None
        self.db_src_name = None


import logging
class OperationalPipelineMetadata:

    HOOK_TYPE = 'Hook'
    OP = '%e2e_operational%'

    def __init__(self):
        self.output_file = None
        self.input_file = None
        self.step_error = {}
        self.step_traces = {}
        self.dest_auth_usr = None
        self.dest_auth_pwd = None
        self.timer = {}
        self.logger: logging.Logger = None
        self.transaction = None # Used to indicate that the pipeline is running, not being created
        self.source_type = None
        self.data_type = None
        self.last_run = None
        self.success_msg = None

    
    def is_rerun(self):
        output_file = (self.output_file or '')
        return output_file.startswith('%%') and output_file.endswith('%%')

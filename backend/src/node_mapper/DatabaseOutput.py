from .TemplateNodeType import TemplateNodeType
from controller.RequestContext import RequestContext, OperationalPipelineMetadata
from utils.pipeline import NodeType
from os import getenv as env
from utils.logging.pipeline_logger_config import handle_pipeline_log
from pathlib import Path
import logging
import warnings
from services.pipeline.OperationPipeline import OperationPipeline
from internationalization.email import labels
from os import getenv as env
from node_mapper.utils import email as EmailUtil
from node_mapper.FileOutput import FileOutput


intl = labels[env('APP_LANG')]

class DatabaseOutput(TemplateNodeType):
    """ Bucket type mapping class """

    def __init__(self, data: dict, context: RequestContext, component_id = None):
        """ Initialize the instance """
        
        if context.operational_metadata.transaction == 'STOP':
            return

        self.parse_to_literal = ['outdb_secret_name']

        # When instance is created only to get the template 
        # Nothing more takes place except for the template itself
        if data is None: return None

        self.context = context
        self.component_id = data['componentId']
        self.context.emit_start(self, '')

        if data['componentId'] in context.transaction_trace:
            return

        if context.operational_metadata.source_type == \
            OperationalPipelineMetadata.HOOK_TYPE.lower():
            if context.operational_metadata.transaction == True:
                
                if not(context.operational_metadata.output_file):
                    return #

                logger = context.operational_metadata.logger
                context.success_emitted = True

                pipeline_name = context.pipeline_name
                namespace = context.transaction_namespace
                connection_name = data['outDBconnectionName']
                data_file = context.operational_metadata.output_file

                self.json_to_database(pipeline_name, namespace, connection_name, data_file, data['destTable'])

                context.transaction_trace[data['componentId']] = True
                handle_pipeline_log(f'pipeline.success.conclusion', logger)

                folder = 'received'
                if context.operational_metadata.input_file:
                    source_file = context.operational_metadata.input_file
                    in_file_path = Path(context.operational_metadata.input_file)
                    processed_name = in_file_path.with_name(context.operational_metadata.input_file.split('/')[-1].replace('lock.','completed.'))
                    result, error_msg = FileOutput({}).s3_upload(None, context.transaction_namespace, source_file, source_file.rsplit('/')[-1].split('.',2)[-1], folder)
                    in_file_path.rename(processed_name)
                    handle_file_archiving_logs(result, context, error_msg, source_file)
                
                if context.operational_metadata.output_file:
                    out_file = context.operational_metadata.output_file
                    file_path = Path(out_file)
                    processed_name = file_path.with_name(out_file.split('/')[-1].replace('lock.','completed.'))
                    result, error_msg = FileOutput({}).s3_upload(None, context.transaction_namespace, out_file, out_file.rsplit('/')[-1].split('.',2)[-1], folder)
                    file_path.rename(processed_name)
                    handle_file_archiving_logs(result, context, error_msg, out_file)

                context.handle_operational_completion_checkpoint()
                ...
            else:
                if len(context.operational_metadata.timer.keys()) > 0:
                    timer_settings = self.context.operational_metadata.timer
                    settings = { 'periodicity': None, 'ppline_label': context.pipeline_name, 'operational': True }

                    from services.workspace.Workspace import Workspace
                    settings = { 'settings': { **settings, **timer_settings } }
                    polling = context.operational_metadata.timer.get('polling')
                    Workspace.handle_pipeline_schedule(settings, context.user, context.pipeline_name, polling)
                ...
            context.emit_ppsuccess()
            return
            
        
        self.output_dest_name = data['databaseName'].replace('-','_')
        # outdb_secret_name is mapped to any pipeline template (in the /pipeline_templates folder) 
        # and this takes place according to the logic implemented on the 
        # TemplateNodeType.parse_destination_string which is inherited by ant nodeType (e.g. DatabaseOutput)
        self.outdb_secret_name = data['outDBconnectionName']
        self.context.pipeline_metadata.destination_secret = self.outdb_secret_name
        self.context.pipeline_metadata.destination_type = NodeType.SQL_DEST + f'({data['dbengine']})'


    def run(self) -> None:
        """ Run the initial steps """
        return True
    

    def archive_file(self):
        url = env('S3_URL')
        user = env('ACCESS_KEY')
        _pass = env('SECRET_KEY')
        ...

    
    def json_to_database(self, pipeline_name, namespace, connection_name, source_file, target_table):
        import json
        import dlt
        from services.workspace.SecretManager import SecretManager
        from utils.DestinationQueryUtil import DestinationQueryUtil
        from sqlalchemy.engine import make_url

        secret = SecretManager.get_db_secret(namespace, connection_name, from_pipeline=True)
        connection_url = secret['connection_url']
                        
        db_engine = DestinationQueryUtil._detect_database_engine(connection_url)
        destination = None

        if db_engine == 'postgresql':
            destination = dlt.destinations.postgres(connection_url)
        else:
            destination = dlt.destinations.sqlalchemy(f'{connection_url}')

        @dlt.resource(
            table_name=target_table,
            write_disposition="append"
        )
        def read_json(file_path: str):
            with open(file_path, "r", encoding="utf-8") as f:
                yield json.load(f)

        pipeline = dlt.pipeline(
            pipeline_name=f'operational_{namespace}_{pipeline_name}', 
            destination=destination, 
            dataset_name=make_url(connection_url).database
        )

        #load_info = pipeline.run(read_json(source_file))
        #print(load_info)
        self.run_pipeline(pipeline, read_json(source_file))


    def run_pipeline(self, pipeline, source):

        context = self.context
        from services.logging.LoggingService import PipelineLogForwarder
        logger = self.context.operational_metadata.logger

        forwarder = PipelineLogForwarder(logger)
        forwarder.setLevel(logging.INFO)

        logging.captureWarnings(True)
        warnings.simplefilter("always")

        dlt_logger = logging.getLogger("dlt")
        warn_logger = logging.getLogger("py.warnings")
        dlt_logger.addHandler(forwarder)
        warn_logger.addHandler(forwarder)

        try:
            load_info = pipeline.run(source)
            load_info.raise_on_failed_jobs()
            handle_pipeline_log(
                f"Pipeline succeeded: {load_info.dataset_name} "
                f"(warnings: {forwarder.warning_count}, errors: {forwarder.error_count})",
                logger,
            )
            
            msg = intl['IN_SUCCESS_OPR_MSG']\
                .replace('{pp_name}', context.pipeline_name)\
                .replace('{errs}', str(forwarder.error_count))\
                .replace('{warns}', str(forwarder.warning_count))
            
            EmailUtil.operation_success_email(context, msg)

        except Exception as error:
            forwarder.error_count += 1
            handle_pipeline_log(f"Pipeline failed: {str(error)}", logger, error=True)

            msg = intl['IN_ERROR_OPR_MSG']\
                .replace('{pp_name}', context.pipeline_name)\
                .replace('{errs}', str(forwarder.error_count))\
                .replace('{warns}', str(forwarder.warning_count))

            OperationPipeline.send_operation_fail_email(context.start_time, context.pipeline_name, msg)
            raise
        finally:

            dlt_logger.removeHandler(forwarder)
            warn_logger.removeHandler(forwarder)
            logging.captureWarnings(False)
            context.operational_metadata.step_traces['total_errors'] = forwarder.error_count
            context.operational_metadata.step_traces['total_warns'] = forwarder.warning_count



def handle_file_archiving_logs(result, context, error_msg, source_file):
    if result == False:
        handle_pipeline_log(error_msg, context.operational_metadata.logger, True)
    else:
        handle_pipeline_log(f'Archiving the received file: {source_file}', context.operational_metadata.logger, False)
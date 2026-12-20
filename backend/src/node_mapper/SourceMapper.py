from .TemplateNodeType import TemplateNodeType
from controller.RequestContext import RequestContext
import logging
from services.admin.MappingTemplateService import MappingTemplateService
from utils.DestinationQueryUtil import DestinationQueryUtil as SQLDBSource
from utils.mappers.data_to_xml import render_xml
import os
from pathlib import Path
from services.admin.DataFlowService import DataFlowService
import json
from utils.logging.pipeline_logger_config import handle_pipeline_log
from datetime import datetime, timezone
from services.pipeline.OperationPipeline import OperationPipeline
from internationalization.email import labels
from os import getenv as env

intl = labels[env('APP_LANG')]

class SourceMapper(TemplateNodeType):
    """
    SourceMapper type mapping class
    """

    operational = '%e2e_operational%'

    def __init__(self, data: dict, context: RequestContext = None, component_id = None):
        """ Initialize the instance """

        self.template = ''
        if len(data.keys()) == 0: return

        from controller.pipeline import BasePipeline
        file_dir = BasePipeline.folder+'/operations/mappedxml/'+data['namespace']
        os.makedirs(file_dir, exist_ok=True)

        from services.pipeline.DltPipeline import DltPipeline
        logger = DltPipeline.get_pipeline_logger(context)
        context.operational_metadata.logger = logger
        errors = context.operational_metadata.step_error.keys()

        try:
            self.context = context

            if len(errors) > 0: return
            
            if context.operational_metadata.is_rerun():
                return #Nothing to be processed at this level, passed down to the next node

            self.component_id = data['componentId']

            self.context.pipeline_metadata.dest_dw_name = SourceMapper.operational
            result = MappingTemplateService.get_template_records(data['namespace'], data['selectedTemplate'])
            handle_pipeline_log(f'Fetching pipeline details', logger, False)

            if context.operational_metadata.transaction == True:
                context.handle_operational_init_checkpoint()
                # Timestamp format 'YYYY-MM-DD HH:MM:SS.sss-HH:MM' (no space before offset, colon included)
                # works natively for both PostgreSQL (TIMESTAMPTZ) and MySQL 8.0.19+ (TIMESTAMP/DATETIME).
                # TODO: For Oracle use `TIMESTAMP 'YYYY-MM-DD HH:MM:SS.sss -HH:MM'`, 
                #       and for SQL Server use `CAST('YYYY-MM-DD HH:MM:SS.sss -HH:MM' AS DATETIMEOFFSET)`.
                last_run, query = None, result['result'][0][3]

                if (result['result'][0][3] or '').__contains__('AS __e2e_mapped_incr_col__'):
                    # Last run is placeholder is replaced by the last tim the pipeline run
                    last_run = context.operational_metadata.last_run
                    query = str(query).replace(':last_run_datetime', f' NULL ' if not(last_run) else f"'{last_run}'")
                    last_run = None

                query = str(query).replace(':last_run_datetime', ' NULL ')
                query_result = SQLDBSource.query_sql_database(query, data['namespace'], result['result'][0][2])
                handle_pipeline_log(f'Data source records fetch ran', logger, False, display=True)

                if not self.handle_alternate_flow(query_result, context, logger):
                    return

                template = result['result'][0][5]
                fields = query_result['normalized_fields']
                rows = query_result['result']
                
                dt = datetime.now(timezone.utc)
                handle_pipeline_log(f'Total of records to be written to the output: {len(rows)}', logger, False, display=True)
                
                xml_content = render_xml(template, fields, rows)

                file_seq = '001' #TODO: Implement real counter for amout of files send in the day
                entty_name = 'XYZ' #TODO: Implement value fetching from configuration/settings
                entity_code = 'AO01921908' #TODO: Implement value fetching from configuration/settings

                file_name = f'DIMSDD{entty_name}{str(dt.strftime("%Y%m%d%H%M%S"))}{file_seq}{entity_code}.I'

                (Path(file_dir) / file_name).write_text(xml_content, encoding='utf-8')
                self.context.operational_metadata.output_file = f'{file_dir}/{file_name}'

                if(len(rows) > 0):
                    last_run = f'{str(query_result['result'][-1][-1])}'
                    msg = intl['SUCCESS_OPR_MSG'].replace('{count_records}', str(len(rows)))
                    DataFlowService().update_flow_last_run(data['namespace'], last_run, context.pipeline_name)
                    handle_pipeline_log(msg, logger, False)
                    context.operational_metadata.success_msg = msg

            else:
                # In case .transaction is not True then it's pipeline creation flow
                record = { 
                    'pipeline': context.pipeline_name,
                    'id_source': result['result'][0][4], 
                    'source_type': 'XML', 
                    'destination': json.dumps(str(data['destinationSetting']).replace("'",'"')),
                    'node_connections': json.dumps(str(list(context.connections)).replace("'",'"')),
                    'node_list': json.dumps(str(context.node_params).replace("'",'"'))
                }
                DataFlowService().create_flow([record], data['namespace'])
                handle_pipeline_log(f'Created the pipeline instance for {context.pipeline_name}', logger, False)

            self.notify_completion_to_ui()
            
        except Exception as error:
            cur_error = f'Error while creating XML file: {str(error)}'
            handle_pipeline_log(f'Error while generating the output data source mapper output: {str(errors)}', logger, True)
            self.context.operational_metadata.step_error['SourceMapper'] = str(error)
            print(cur_error)
            self.notify_failure_to_ui('SourceMapper',error)
            OperationPipeline.send_operation_fail_email(context.start_time, context.pipeline_name, cur_error)


    def run(self):
        """
        Run the initial steps
        """
        super().run()
        
        # No need to handle secrets here - template will handle secret retrieval
        # Following SQLDatabase pattern where secrets are handled in the pipeline template
        try:
            logging.info(f'Worked with value: {self.bucket_url} and {self.file_pattern}')
        except:
            ...


    def handle_alternate_flow(self, query_result, context: RequestContext, logger):
        # Returns false in case no data is found or if there was an error while trying to get data

        if len(query_result['result']) == 0:
            context.operational_metadata.transaction = 'STOP'
            handle_pipeline_log(f'No data found for {context.pipeline_name} at {str(datetime.now())}', logger, False, display=True)
            return False
                
        if query_result.get('error'):
            context.operational_metadata.transaction = 'STOP'
            
            msg = intl['ERROR_OPR_MSG']\
                .replace('{pp_name}', context.pipeline_name)\
                .replace('{sdate}', context.start_time)
            
            handle_pipeline_log(f'{msg} -> {query_result.get('result')}', logger, True, display=True)
            OperationPipeline.send_operation_fail_email(context.start_time, context.pipeline_name, msg)
            return False
        
        return True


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

            self.component_id = data['componentId']

            self.context.pipeline_metadata.dest_dw_name = SourceMapper.operational
            result = MappingTemplateService.get_template_records(data['namespace'], data['selectedTemplate'])
            handle_pipeline_log(f'Fetching pipeline details', logger, False)

            if context.operational_metadata.transaction == True:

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

                query_result = SQLDBSource.query_sql_database(query, data['namespace'], result['result'][0][2])
                handle_pipeline_log(f'Data source records fetch ran', logger, False, display=True)

                if len(query_result['result']) == 0:
                    context.operational_metadata.transaction = 'STOP'
                    handle_pipeline_log(f'No data found for {context.pipeline_name} at {str(datetime.now())}', logger, False, display=True)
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
                    DataFlowService().update_flow_last_run(data['namespace'], last_run, context.pipeline_name)

                handle_pipeline_log(f'Data Mapping run successfull for {len(rows)} records', logger, False)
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
                handle_pipeline_log(f'Created the pipeline instance record: {context.pipeline_name}', logger, False)

            self.notify_completion_to_ui()
            
        except Exception as error:
            handle_pipeline_log(f'Error while generating the output data source mapper output: {str(errors)}', logger, True)
            self.context.operational_metadata.step_error['SourceMapper'] = str(error)
            print(f'Error while creating XML file: {str(error)}')
            self.notify_failure_to_ui('SourceMapper',error)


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



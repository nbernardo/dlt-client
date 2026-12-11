from .TemplateNodeType import TemplateNodeType
from controller.RequestContext import RequestContext, intl
import os
from services.pipeline.DltPipeline import DltPipeline
from controller.file_upload import BaseUpload
from utils.BucketConnector import BucketConnector
from utils.pipeline import NodeType
from services.workspace.Workspace import Workspace
import logging
from controller.RequestContext import RequestContext, OperationalPipelineMetadata
from utils.logging.pipeline_logger_config import handle_pipeline_log
import json
from services.pipeline.OperationPipeline import OperationPipeline

class Bucket(TemplateNodeType):
    """
    Bucket type mapping class
    """

    def __init__(self, data: dict, context: RequestContext = None, component_id = None):
        """
        Initialize the instance
        """
        
        try:
            self.context = context
            self.context.bucket_source = True
            self.bucket_path_prefix = ""
            self.template_type = 'non_database_source'
            
            if data.get('operational'):
                if context.operational_metadata.transaction == True:
                    context.handle_operational_init_checkpoint()
                    if context.operational_metadata.input_file and \
                        str(context.operational_metadata.input_file or '').endswith('.json'):

                        context.operational_metadata.output_file = context.operational_metadata.input_file
                    return
                
                context.operational_metadata.source_type = OperationalPipelineMetadata.HOOK_TYPE.lower()
                self.source_backet_listener(data, context)
                context.operational_metadata.timer['type'] = 'bucket-hook'
                context.operational_metadata.timer['bucketUrl'] = data.get('listenFolderPath', '').strip()
                context.operational_metadata.timer['polling'] = True if data.get('polling',None).strip() == 'on' else None
                context.operational_metadata.timer['filePattern'] = data.get('listenFolderPattern')

                return

            # Check if S3 authentication is needed
            # TODO: implement other cloud providers
            self.context.use_s3_auth = False
            if context.is_cloud_url:
                self.context.use_s3_auth = True
                self.template = DltPipeline.get_s3_auth_transform_template() if\
                      self.context.transformation != None else DltPipeline.get_s3_auth_template()
            elif(context.is_cloud_url != True):
                self.template = DltPipeline.get_template()\
                                    if context.transformation == None else DltPipeline.get_transform_template()
            else:
                # Default to anonymous S3 template
                self.template = DltPipeline.get_s3_no_auth_template()
            
            n = '\n    ' if self.context.transformation != None else '\n'
            self.template = self.parse_destination_string(self.template, n)
            self.context.source_type = 'BUCKET'

            # When instance is created only to get the template 
            # Nothing more takes place except for the template itself
            if data is None: return None
            if len(data.keys()) == 0: return None

            self.context.pipeline_metadata.source_type = NodeType.FS_SOURCE
            
            user_folder = BaseUpload.upload_folder+'/'+context.user            
            self.component_id = data['componentId']
            # bucket_url is mapped in /pipeline_templates/simple.txt
            user_folder = BaseUpload.upload_folder+'/'+context.user

            landingzone = Workspace.get_landingzone()
            if landingzone and data.get('namespacePath',False) == False:
                self.bucket_url = landingzone[0]
            else:
                self.bucket_url = data['bucketUrl'] if int(data['bucketFileSource']) == 2 else user_folder

            self.parse_to_literal = ['read_file_type']
            self.namespace = data['namespace']

            # primary_key is mapped in /pipeline_templates/simple.txt and simple_transform_field.txt
            self.primary_key = data.get('primaryKey', 'UNDEFINED')
            
            # S3 Authentication parameters (for Secret Manager integration)
            if self.context.use_s3_auth:
                # Store connection name for secret retrieval (following SQLDatabase pattern)
                self.connection_name = data.get('connectionName', '')
                secret = BucketConnector.validate_and_prepare_s3_config(None, self.namespace, self.connection_name)
                self.bucket_url = f's3://{secret[0]['bucket_name']}/'
                self.context.pipeline_metadata.source_secret = self.connection_name
                self.context.pipeline_metadata.source_type = NodeType.S3_SOURCE
                
                # Validate required connection name
                if not self.connection_name:
                    raise ValueError('S3 authentication requires connectionName for secret retrieval')
            
            if 'readFileType' in data:
                if type(data['readFileType']) == list: data['readFileType'] = data['readFileType'][0]
            
            if 'readFileType' in data:
                if self.context.transformation == None and  data['readFileType'] == 'jsonl':
                    self.read_file_type = 'jsonl'
                else:
                    self.read_file_type = 'ndjson' if data['readFileType'] == 'jsonl' else data['readFileType']

            self.context.emit_start(self, '')

            # file_pattern is mapped in /pipeline_templates/simple.txt
            file_path = data['filePattern'].split('.')
            file_pattern_name = ''.join(file_path[0:-1])+'*.'+file_path[-1]
            self.file_pattern = file_pattern_name

            context.pipeline_metadata.tables_pks = [data.get('primaryKey', None)]
            context.pipeline_metadata.dest_tables = [str(file_path[0:-1]).replace('-','_').replace("'",'').strip('[]')]

            if context.pipeline_metadata.existing_wd != None and self.context.pipeline_metadata.source_type == NodeType.FS_SOURCE:
                self.ppline_dest_table = context.pipeline_metadata.dest_tables[0]
                context.pipeline_metadata.db_src_name = self.ppline_dest_table
            # To point to the 
            self.bucket_file_source = data['bucketFileSource']
            if(str(data['bucketFileSource']).endswith('.csv') and not str(data['bucketFileSource']).endswith('*.csv')):
                self.bucket_file_source = data['bucketFileSource'].replace('.csv','*.csv')
            
        except Exception as error:
            if context.operational_metadata.transaction == True:

                msg = intl['IN_ERROR_OPR_MSG']\
                    .replace('{pp_name}', context.pipeline_name)\
                    .replace('{errs}', '1')\
                    .replace('{warns}', '0')
                
                OperationPipeline.send_operation_fail_email(context.start_time, context.pipeline_name, msg)
            self.notify_failure_to_ui('Bucket',error)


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
        if self.context.operational_metadata.source_type != OperationalPipelineMetadata.HOOK_TYPE.lower():
            return self.check_bucket_url()


    def check_bucket_url(self):

        if self.context.use_s3_auth: return

        is_cloud_url = str(self.bucket_url).replace(' ','').__contains__('://')
        path_exists = os.path.exists(self.bucket_url)
        file_exists = os.path.exists(self.bucket_url+'/'+str(self.file_pattern).replace('*',''))
        error = None
        if not path_exists and is_cloud_url == False:
            error = 'Specified bucket url does not exists'
        if not file_exists and is_cloud_url == False:
            error = f'Files with specified patterns "{self.file_pattern}" does not exists'
        else:
            # Notify the UI that this step completed successfully
            return self.notify_completion_to_ui()

        if is_cloud_url:
            backet_path_pieces = str(self.bucket_url).split('/',3)

            if len(backet_path_pieces) > 3:
                self.bucket_path_prefix = backet_path_pieces[3]

        return self.notify_failure_to_ui('Bucket',error)


    def source_backet_listener(self, data: dict = None, context: RequestContext = None):
            from services.admin.DataFlowService import DataFlowService
            self.template = '' # Template set is important as the flow still considers some regular (no operationl) pipeline checking 
            # In case .transaction is not True then it's pipeline creation flow

            context.pipeline_metadata.dest_dw_name = OperationalPipelineMetadata.OP
            logger = DltPipeline.get_pipeline_logger(context)
            context.operational_metadata.logger = logger


            record = { 
                'pipeline': context.pipeline_name,
                'destination': json.dumps(str(data.get('destinationSetting','')).replace("'",'"')),
                'node_connections': json.dumps(str(list(context.connections)).replace("'",'"')),
                'node_list': json.dumps(str(context.node_params).replace("'",'"')),
                'creds': json.dumps({}),
                'hook': data.get('hookEndpoint', ''),
            }
            DataFlowService().create_hooked_flow([record], context.transaction_namespace)
            handle_pipeline_log(f'Created the pipeline instance record: ', logger, False)
            context.transaction_trace[data['componentId']] = True
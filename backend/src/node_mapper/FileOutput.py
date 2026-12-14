from .TemplateNodeType import TemplateNodeType
from controller.RequestContext import RequestContext
import logging
from minio import Minio
from services.workspace.SecretManager import SecretManager
import requests
import os
from utils.logging.pipeline_logger_config import handle_pipeline_log
from os import getenv as env
from services.pipeline.OperationPipeline import OperationPipeline
from node_mapper.utils import email as EmailUtil
from services.pipeline.DltPipeline import create_execution_id

class FileOutput(TemplateNodeType):
    """
    FileOutput type mapping class
    """

    def __init__(self, data: dict, context: RequestContext = None, component_id = None):
        """ Initialize the instance """

        if len(data.keys()) == 0: return

        if context.operational_metadata.transaction == 'STOP':
            return
        
        rerun_id, file_handle_err = None, None
        try:
            
            self.context = context
            errors = self.context.operational_metadata.step_error.keys()
            if len(errors) > 0: return
            
            self.component_id = data['componentId']
            logger = context.operational_metadata.logger

            if context.operational_metadata.transaction != True:
                # In case .transaction is not True then it's pipeline creation flow
                timer_settings = self.context.operational_metadata.timer
                settings = { 'periodicity': None, 'ppline_label': context.pipeline_name, 'operational': True }

                if 'timeUnit' in timer_settings:
                    from services.workspace.Workspace import Workspace
                    settings = { 'settings': { **settings, 'type': timer_settings['timeUnit'], 'time': timer_settings['timeValue'] } }
                    Workspace.handle_pipeline_schedule(settings, context.user, context.pipeline_name)
            
            else:
                secrets = SecretManager.get_secret(context.transaction_namespace, data['selectedSecret'])

                if context.operational_metadata.is_rerun():
                    rerun_id = create_execution_id()
                    self.rerun_id = rerun_id
                    handle_pipeline_log(f'RerunRef({rerun_id}) - Pipeline rerun started', logger)
                else:
                    handle_pipeline_log(f'Fetched file output repo credentials', logger, False)
                    handle_pipeline_log(f'The output repository is {data['selectedOutputType']}', logger, False)

                source_file = context.operational_metadata.output_file.replace('%%','')
                file_name, file_handled = source_file.split('/')[-1], False

                if (secrets or {}).get('type') == 'Remote':
                    from services.remote_access.RemoteAccessService import RemoteAccessService
                    s = secrets
                    srv_details = { 'host': s.get('url'),  'usr': s.get('usr'), 'pwd': s.get('pdw') }
                    result = RemoteAccessService().scp_process({ 'secret': srv_details, 'file_name': source_file })
                    file_handled = not(result.get('error') == True)
                    file_handle_err = result.get('result')

                elif data['selectedOutputType'] == 'S3':
                    file_handled, _ = self.s3_upload(secrets, context.transaction_namespace, source_file, file_name)
                    if(file_handled != False): handle_pipeline_log(f'S3 file uploaded succesfully', logger, False)
                
                elif data['selectedOutputType'] == 'MFT':
                    file_handled = self.mft_sftpgo(secrets, source_file, f'/{context.transaction_namespace}/')
                    if(file_handled != False): handle_pipeline_log(f'MFT file uploaded succesfully', logger, False)
                
                if file_handled == False:
                    self.notify_failure_to_ui('FileOutput',self.context.operational_metadata.step_error['FileOutput'])
                    context.handle_operational_fail_checkpoint()
                    OperationPipeline.send_operation_fail_email(context.start_time, context.pipeline_name, str(file_handle_err))
                    return
                
                context.handle_operational_completion_checkpoint()

            context.success_emitted = True

            if context.operational_metadata.is_rerun():
                handle_pipeline_log(f'RerunRef({rerun_id}) - Pipeline rerun completed', logger)
                handle_pipeline_log(f'RerunRef({rerun_id}) - pipeline.success.conclusion', logger)
            else:
                handle_pipeline_log(f'pipeline.success.conclusion', logger)

            self.notify_completion_to_ui()
            context.emit_ppsuccess()

            EmailUtil.operation_success_email(context)

        except Exception as error:
            handle_pipeline_log(f'Error while rerunning the pipeline: {str(error)}', logger, True)
            context.handle_operational_fail_checkpoint()
            if context.operational_metadata.is_rerun():
                handle_pipeline_log(f'RerunRef({rerun_id}) - File handling error: {str(file_handle_err)}', logger, True)
                handle_pipeline_log(f'RerunRef({rerun_id}) - Error while rerunning the pipeline: {str(error)}', logger, True)
            else:
                handle_pipeline_log(f'File handling error: {str(file_handle_err)}', logger, True)
            self.context.operational_metadata.step_error['FileOutput'] = str(error)
            self.notify_failure_to_ui('FileOutput',error)
            OperationPipeline.send_operation_fail_email(context.start_time, context.pipeline_name, str(error))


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


    def get_params(self, secrets):

        user = secrets['apiSettings']['userCredName']
        pwd = secrets['apiSettings']['userCredPass']
        url = secrets['apiSettings']['apiBaseUrl'] or ''

        return user, pwd, url


    def get_path_param(self, url):
        is_secure = url.startswith('https://')
        clean_path = url.replace('http://','').replace('https://','')
        return is_secure, clean_path.split('/')

    
    def s3_upload(self, secrets, namespace, source_file, file, folder = None, return_error = False):

        url = env('S3_URL')
        user = env('ACCESS_KEY')
        pwd = env('SECRET_KEY')
    
        if not(url) or not(user) or not(pwd) and not(secrets):
            return False, None

        if not(url) or not(user) or not(pwd) and secrets:
            user, pwd, url = self.get_params(secrets)

        is_secure, upload_path = self.get_path_param(url)

        host = upload_path[0]
        folder = folder or 'operations'
        bucket = namespace

        if len(upload_path) > 1:
            bucket = upload_path[1]
            if len(upload_path) > 2:
                folder = upload_path[2]

        client = Minio(host, access_key=user, secret_key=pwd, secure=is_secure)

        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)

            client.fput_object(bucket, f'{folder}/{file}', source_file)
            return True, 'Upload run successfully'
        
        except Exception as err:
            error_msg = f'Error while uploading to S3: {str(err)}'

            if hasattr(self, 'context'):
                self.context.operational_metadata.step_error['FileOutput'] = error_msg
                print(error_msg)
                if self.rerun_id: error_msg = f'RerunRef{self.rerun_id} - {error_msg}'
                handle_pipeline_log(error_msg, self.context.operational_metadata.logger, True)

            if return_error:
                return False, error_msg
            return False, error_msg


    def mft_sftpgo(self, secrets, local_file: str, remote_path: str):
        user, pwd, url = self.get_params(secrets)
        auth_res = requests.get(f"{url}/user/token", auth=(user, pwd))
        auth_res.raise_for_status()
        token = auth_res.json()["access_token"]

        headers = {"Authorization": f"Bearer {token}"}
        secret_path = secrets['apiSettings']['endPointsGroup']['apiEndpointPath'][0]

        if secret_path and secret_path != '/':
            remote_path = secret_path

        dest_file = os.path.basename(local_file)
        clean_dir = remote_path.strip('/')
        target_path = f"{clean_dir}/{dest_file}" if clean_dir else dest_file

        try:
            with open(local_file, "rb") as f:
                params = { "path": target_path, "mkdir_parents": "true" }
                res = requests.post(f"{url}/user/files/upload", params=params, headers=headers, data=f)
                res.raise_for_status()
            return True

        except Exception as err:
            error_msg = f"Error while uploading the file into MFT - SFTPgo: {str(err)}"
            print(error_msg)

            if self.rerun_id: error_msg = f'RerunRef{self.rerun_id} - {error_msg}'
            handle_pipeline_log(error_msg, self.context.operational_metadata.logger, True)
            self.context.operational_metadata.step_error['FileOutput'] = error_msg
            return False

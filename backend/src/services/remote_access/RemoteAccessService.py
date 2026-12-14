import paramiko
from scp import SCPClient
from pathlib import Path
import time

class RemoteAccessService:

    def __init__(self):
        pass

    def scp_process(self, settings = {}):
        
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

        [url, usr, pwd, s] = [None, None, None, settings.get('secret')]

        if s:
            [url, usr, pwd] = [s.get('host'), s.get('usr'), s.get('pwd')]
        url = url.split('/',1)
        try:
            ssh.connect(url[0], username=usr, password=pwd, timeout=15)
            with SCPClient(ssh.get_transport()) as scp:
                test_file = f'test{str(time.time())}.txt'
                file_name = settings.get('file_name', test_file)
                folder_path = url[1] if len(url) > 1 else 'tmp'

                # Only when testing connection against the remote server for SCP
                if(file_name == test_file and not(settings.get('isTest'))):
                    return { 'result': 'Uploading file not found: ', 'error': True }
                if(file_name == test_file):
                    with open(test_file, "w") as f:
                        f.write("SCP test successful!")
                        scp.put(file_name, f'/{folder_path}/{test_file}')
                        if(file_name == test_file): ssh.exec_command(f'rm /{folder_path}/{test_file}')
                    Path(test_file).unlink(missing_ok=True)
                else:
                    if(len(url) > 1):
                        dest_file_name = str(file_name).rsplit('/',1)[-1]
                        scp.put(file_name, f'/{folder_path}/{dest_file_name}')
                    ...

                return { 'result': f'Remote connection worked successfully', 'error': False }
        
        except Exception as err:
            print('Error while running scp process: '+str(err))
            return { 'result': 'Error while running scp process: '+str(err), 'error': True }
        finally:
            ssh.close()

    ...
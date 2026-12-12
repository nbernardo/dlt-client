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

        host, usr, pwd = None, None, None

        s = settings.get('secret')

        if s:
            [host, usr, pwd] = [s.get('host'), s.get('usr'), s.get('pwd')]
           
        try:
            ssh.connect(host, username=usr, password=pwd, timeout=15)
            with SCPClient(ssh.get_transport()) as scp:
                test_file = f'test{str(time.time())}.txt'
                file_name = settings.get('file_name', test_file)

                # Only when testing connection against the remote server for SCP
                if(file_name == test_file and not(settings.get('isTest'))):
                    return { 'result': 'Uploading file not found: ', 'error': True }
                if(file_name == test_file):
                    with open(test_file, "w") as f:
                        f.write("SCP test successful!")
                        scp.put(file_name, f'/tmp/{test_file}')
                        if(file_name == test_file): ssh.exec_command(f'rm /tmp/{test_file}')
                    Path(test_file).unlink(missing_ok=True)

                return { 'result': f'Remote connection worked successfully', 'error': False }
        
        except Exception as err:
            print('Error while running scp process: '+str(err))
            return { 'result': 'Error while running scp process: '+str(err), 'error': True }
        finally:
            ssh.close()

    ...
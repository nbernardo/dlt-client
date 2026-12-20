import subprocess
from pathlib import Path
import uuid
import os
import duckdb
import re
from utils.duckdb_util import DuckdbUtil
from tabulate import tabulate
from services.pipeline.DltPipeline import DltPipeline
import schedule
import threading
from flask import current_app
import logging
from decimal import Decimal
import json

pattern = r'^use.*$'


def _run_async(fn, *args, **kw):
    app = current_app._get_current_object()
    def wrapped():
        with app.app_context():
            fn(*args, **kw)
    threading.Thread(target=wrapped, daemon=True).start()

class Workspace:
    
    editorLanguages = {
        'PYTHON': 'python-lang',
        'SQL': 'sql-lang',
    }

    duckdb_open_connections = {}
    duckdb_open_errors = {}

    def __init__(self):
        self.sql_run_last_ppline_file = None

    @staticmethod
    def connect_to_duckdb(database, user):
        if database in Workspace.duckdb_open_connections:
            return {
                'connection': Workspace.duckdb_open_connections[database]
            }

        try:
            from controller.pipeline import BasePipeline
            folder = BasePipeline.folder+'/duckdb/'+user
            db_cnx = duckdb.connect(f'{folder}/{database}', read_only=True)
            Workspace.duckdb_open_connections[database] = db_cnx

        except Exception as e:
            return {
                'status': False,
                'message': f'Error on connecting to database {database}'               
            }

        return {
            'status': True,
            'message': f'Connection created successfully to {database}',
            'connection': Workspace.duckdb_open_connections[database]
        }


    @staticmethod
    def disconnect_duckdb(database, session):

        try:
            if database in Workspace.duckdb_open_connections:
                del Workspace.duckdb_open_connections[database]
            Workspace.duckdb_open_connections[database].close()


        except Exception as e:
            return {
                'status': False,
                'message': f'Error on disconnecting from database {database}'                
            }
        
        return {
            'status': True,
            'message': f'Disconnected successfully from {database}'
        }


    @staticmethod
    def run_python_code(payload):
        # create a fiile to hold the submitted code to be ran
        file_path = f'{Workspace.get_code_path()}/code_{uuid.uuid4()}.py'
        with open(file_path, 'x+') as _file:
            _file.write(payload)

        try:
            result = subprocess.run(['python', file_path],
                                check=True,
                                capture_output=True,
                                text=True)
            
            final_result = result.stdout \
                if result.stderr == '' or result.stderr == 0 \
                else result.stderr
            
        except subprocess.CalledProcessError as err:
            final_result = err.stderr

        if os.path.exists(file_path):
            #Remove the file after the code runs
            Workspace.remove_code_file(file_path)

        return final_result
        

    @staticmethod
    def execute_sql_query(code,user):
        instance = Workspace()
        queries = instance.parse_sql_query(code)
        queries = [Workspace.connect_and_run_sql_code(q['dbase'],q['table'],user) for q in queries if q is not None]
        
        return queries


    @staticmethod
    def run_sql_code(database, query_string):
        
        try:
            con = Workspace.duckdb_open_connections[database]
            con.execute(query_string)
            result = con.fetchall()
            return result
        except Exception as err:
            return str(err)


    @staticmethod
    def connect_and_run_sql_code(database, query_string, user):
        
        try:
            con = Workspace.connect_to_duckdb(f'{database}.duckdb',user)['connection']
            con.execute(query_string)
            result = con.fetchall()
            return tabulate(result, tablefmt="grid")
        
        except Exception as err:
            return str(err)
        

    def parse_sql_query(self, code):

        lines = code.replace('\n',' ').split(';')
        if(lines[-1:] == ''): lines.pop()

        def parse_use_stmt(stmt):
            self.sql_run_last_ppline_file = stmt.split('use ')[1].strip()
            return None
        
        def parse_sql(table):
            dbase = self.sql_run_last_ppline_file
            return { 'dbase': dbase, 'table': table }

        return [
            (parse_sql(line) if not re.match(pattern, line) else parse_use_stmt(line)) 
                for line in lines
        ]


    @staticmethod
    def list_duckdb_dest_pipelines(files_path, user, ppelines, pipeline_schedules: dict = {}):

        if(not os.path.exists(files_path)):
            return {'no_data': False if len((ppelines or {}).keys()) > 0 else True }
        
        skip_tables = ['_dlt_loads','_dlt_pipeline_state','_dlt_pipeline_state','_dlt_version']

        #folder = Workspace.get_duckdb_path_on_ppline()        
        file_list = os.listdir(files_path)
        result = { 'db_path': files_path } 
        tables = []
        k = None
        prev_key = None

        for _file in file_list:

            if _file.startswith('__e2estage_'): continue

            if _file.endswith('.duckdb') or _file.endswith('.db'):
                ppline_name = str(_file).replace('.duckdb','')
                if ppelines.get(ppline_name, {}).get('ignore'): 
                    del ppelines[ppline_name]
                    continue
                
                if (ppline_name in ppelines and not(ppline_name in pipeline_schedules.get('data', {}))): 
                    if(len(ppelines[ppline_name].values()) > 0): continue
                    
                if _file not in result:
                    if ppline_name in ppelines:
                        del ppelines[ppline_name]
                    result[_file] = {}

                curr_schedule = pipeline_schedules['data'].get(ppline_name, None)
                # if DuckDBCache.get(f'{files_path}{_file}') != None:
                #     result[_file][k] = { 
                #         'ppline': ppline_name,
                #         'dbname': None, 'table': [], 'db_size': None, 'col_count': 0, 'fields': [],
                #         'flag': 'Pipeline tables in use by another process/Job',
                #         'is_scheduled': curr_schedule.get('time') != None,
                #         'is_scheduled_paused': curr_schedule.get('is_paused'),
                #         'short_settings': f'{curr_schedule.get('periodicity')} {curr_schedule.get('time')} {curr_schedule.get('type')}' if curr_schedule != None else '',
                #     }
                #     continue
                files_path = files_path[0:-1] if str(files_path).endswith('/') else files_path
                tables_list = Workspace.get_tables(f'{files_path}/{_file}',None, user)

                if 'error' in tables_list: 
                    continue
                
                tables = tables_list['tables'].fetchall()
                if len(tables) == 0:
                    sched = curr_schedule if curr_schedule else {}
                    result[_file]['notable'] = { 
                        'is_scheduled': sched.get('time') != None,
                        'is_scheduled_paused': sched.get('is_paused') if sched != None else '',
                        'short_settings': f'{sched.get('periodicity')} {sched.get('time')} {sched.get('type')}' if sched != None else '',
                        'ppline': ppline_name, 'dbname': f'REF: {sched.get('reference_pipeline')}', 'table': 'No table',
                    }

                for t in tables:

                    if t[2] not in skip_tables:
                        ppline = t[0]
                        dbname = t[1]
                        table = t[2]
                        db_size = t[3]
                        col_count = t[4]
                        col_name = t[5]
                        col_type = t[6]
                        k = f'{ppline}-{dbname}-{table}'

                        if dbname.endswith('_staging'):
                            continue

                        if(k != prev_key):
                            result[_file][k] = { 
                                'ppline': ppline,
                                'dbname': dbname,
                                'table': table, 
                                'db_size': db_size,
                                'col_count': col_count,
                                'fields': [{ 'name': col_name, 'type': col_type }],
                                'dest': 'duckdb',
                                'connection_name': None,
                                'is_scheduled': curr_schedule.get('time') != None if curr_schedule != None else '',
                                'is_scheduled_paused': curr_schedule.get('is_paused') if curr_schedule != None else '',
                                'short_settings': f'{curr_schedule.get('periodicity')} {curr_schedule.get('time')} {curr_schedule.get('type')}' if curr_schedule != None else '',
                            }

                        else:
                            result[_file][k]['fields'].append({ 'name': col_name, 'type': col_type })

                    prev_key = k
                k = None

        return result

    @staticmethod
    def fetch_destination_metadata(dest_type, namespace, connection_name, tables):
        """
        Fetch metadata (schema, columns) for destination tables
        
        Args:
            dest_type: Type of destination ('sql', 'bigquery', 'databricks', etc.)
            namespace: User namespace
            connection_name: Connection name from pipeline
            tables: List of table names
            
        Returns:
            dict: Mapping of table_name -> {schema, columns}
        """        
        metadata_map = {}
        
        if not connection_name:
            return metadata_map
        
        # Clean table names
        clean_tables = [t.strip().replace("'",'').replace('"','') for t in tables if t.strip()]
        
        if not clean_tables:
            return metadata_map
        
        return metadata_map


    @staticmethod
    def list_pipeline_from_files(files_path, pipeline_schedules: dict = {}, metadata_by_pipeline = {}, metadata = {}, __namespace = None, archived = None):
        
        from utils.pipeline.Enums import SQL_DB
        result = {} 

        from services.admin.DataFlowService import DataFlowService
        operation_ppline = DataFlowService.get_data_flow(files_path.rsplit('/',2)[-2])

        for oper_row in operation_ppline['result']:
            if not(pipeline_schedules): continue
            ppline_name = oper_row[0]
            result[f'{ppline_name}'] = { '%operation%': '' }
            sched_settings = pipeline_schedules.get('data', {}).get(ppline_name)
            if(sched_settings):
                result[f'{ppline_name}']['_e2e_schedule'] = {
                    'is_scheduled_paused': sched_settings.get('is_paused'),
                    'short_settings': f'every {sched_settings.get('time')} {sched_settings.get('type')}'
                }


        [namespace, fields] = [(__namespace or '').replace('-','_'), []]
        if(not os.path.exists(files_path)): 
            if len(result.keys()) > 0:
                return result
            return { **result, 'db_path': files_path } if len(result.keys()) > 0 else {}

        result = { **result, 'db_path': files_path }     
        file_list = os.listdir(files_path)
        tables = None
        k = None
        prev_key = None

        for _file_name in file_list:

            _file = _file_name
            ppline_name = None

            if archived:
                if _file.endswith('__archived__.py'):
                    result[_file.replace('__archived__.py', '')] = {}
                continue

            if _file.endswith('__archived__.py'):
                result[_file.replace('__archived__.py', '')] = { 'ignore': True } 
                continue

            is_withmetadata = False
            # Support new format (double underscore)
            if _file.endswith('__withmetadata__.py'):
                ppline_name =_file.replace('__withmetadata__.py', '')
                is_withmetadata = True
                if _file not in result: result[ppline_name] = {}

            # Support new format (double underscore)
            if _file.endswith('__toschedule__.py') and is_withmetadata == False:
                ppline_name =_file.replace('__toschedule__.py', '')
                if _file not in result: result[ppline_name] = {}

            if ppline_name != None:
                
                tables_list = Workspace.get_tables_in_metadata(f'{files_path}/{_file}')

                if 'error' in tables_list: 
                    if ppline_name in pipeline_schedules.get('data', {}):
                        curr_schedule = pipeline_schedules['data'].get(ppline_name)
                        result[ppline_name]['_e2e_schedule'] = {
                            'is_scheduled_paused': curr_schedule['is_paused'] if curr_schedule != None else '',
                            'short_settings': f'{curr_schedule.get('periodicity')} {curr_schedule.get('time')} {curr_schedule.get('type')}' if curr_schedule != None else ''
                        }
                    continue
                
                if not(metadata): metadata = {}

                pipeline_source_and_dest = metadata.get(ppline_name, {})
                if(len(pipeline_source_and_dest) > 0): pipeline_source_and_dest = pipeline_source_and_dest[0]

                source_type = extract_type(pipeline_source_and_dest.get('source_type', ''))
                dest_type = extract_type(pipeline_source_and_dest.get('dest_type', ''))
                dbname = pipeline_source_and_dest.get('dbname', '')
                tables = tables_list['tables']
                connection_name = pipeline_source_and_dest.get('connection_name')

                for table in tables:

                    table_name = table.strip().replace("'",'')
                    if table_name == '': continue

                    k = f'{ppline_name}-{table_name}'
                    
                    [actual_table_name, fields_map_table] = [table_name, '']

                    if __namespace != None:
                        if str(table_name).__contains__('.'):
                            if source_type == SQL_DB.MSSQL: fields_map_table = table_name.replace('.','_')
                            else: fields_map_table = table_name.split('.')[1]

                        fields = metadata_by_pipeline.get(f'{namespace}_at_{ppline_name}',{}).get(fields_map_table, [])

                    if(k != prev_key):
                        if not ('data' in pipeline_schedules): pipeline_schedules['data'] = {}
                        curr_schedule = pipeline_schedules['data'].get(ppline_name)
                        result[ppline_name][table_name] = { 
                            'ppline': ppline_name, 'dbname': dbname,
                            'table': actual_table_name,  # Use actual table name from database
                            'db_size': '', 'col_count': len(fields) if fields else '',
                            'fields': fields, 'dest': dest_type,
                            'connection_name': connection_name,
                            'is_scheduled': pipeline_schedules['data'].get(ppline_name, None) != None,
                            'is_scheduled_paused': curr_schedule.get('is_paused') if curr_schedule != None else '',
                            'short_settings': f'{curr_schedule.get('periodicity')} {curr_schedule.get('time')} {curr_schedule.get('type')}' if curr_schedule != None else '',
                        }

                    else:
                        result[ppline_name][table_name]['fields'].append({ })

                    prev_key = k
                k = None

        return result


    @staticmethod
    def list_duck_dbs_with_fields(files_path, user):

        skip_tables = ['_dlt_loads','_dlt_pipeline_state','_dlt_pipeline_state','_dlt_version']

        #folder = Workspace.get_duckdb_path_on_ppline()
        file_list = os.listdir(files_path)
        result, tables = {}, ''
        table_counter = 0
        current_pipeline = None
        current_schema = None
        
        for _file in file_list:

            if _file.endswith('.duckdb') or _file.endswith('.db'):
                if _file not in result:
                    result[_file] = {}

                ppline_file = f'{files_path}/{_file}'
                columns_list = Workspace.get_tables_and_field(f'{ppline_file}',None, user)

                if 'error' in columns_list: 
                    continue
                
                columns = columns_list['tables'].fetchall()
                for table_name, schema_name, column_name, data_type in columns:

                    if table_name not in skip_tables:

                        k = f'{ppline_file}-{schema_name}-{table_name}'
                        if k not in result:
                            table_counter = table_counter + 1
                            if table_counter > 1: 
                                tables += f'DB-File: {current_pipeline}'
                                tables += f'\nSchema: {current_schema}\n\n'

                            result[k] = True
                            tables += f"{table_counter}. Table: '{schema_name}.{table_name}'\n"\
                                      f'Columns:\n'
                        
                        current_pipeline = ppline_file
                        current_schema = schema_name
                        tables += f'- {column_name}\n'\
                
                tables += f'DB-File: {current_pipeline}'
                tables += f'\nSchema: {current_schema}'
               
        return tables


    @staticmethod
    def get_tables(database = None, where = None, user = None):
        try:
            cnx = DuckdbUtil.get_connection_for(f'{database}')
            cursor = cnx.cursor()
            and_where_clause = f'AND {where}' if where is not None else ''

            new_query = f"""SELECT DISTINCT
                        t.database_name, t.schema_name, t.table_name,
                        t.estimated_size, t.column_count,
                        column_name, data_type 
                    FROM duckdb_tables t 
                    JOIN duckdb_columns c ON t.table_name = c.table_name 
                        WHERE t.schema_name NOT IN ('dwhperformance_meta') {and_where_clause} 
                    ORDER BY t.table_name, column_name"""
            
            logging.info(f'Fetching DuckDb tables: {new_query}')
            
            return { 'tables': cursor.execute(new_query) }
        except duckdb.IOException as err:
            if not(user in Workspace.duckdb_open_errors):
                Workspace.duckdb_open_errors[user] = []

            Workspace.duckdb_open_errors[user].append(str(err))
            return { 'error': True, 'error_list': Workspace.duckdb_open_errors[user] }


    @staticmethod
    def get_tables_in_metadata(file = None):
        try:
            tables = None
            with open(file, mode='r', encoding='utf-8') as content:
                first_metadata_row = content.readlines()[0]
                tables = first_metadata_row.strip().replace("'",'').replace('"','').split('dest_tables=')[1]
                tables = tables\
                            .replace('[','')\
                            .replace(']','')\
                            .replace('\n','').split(',')
            
            return { 'tables': tables }
        except Exception as err:
            return { 'error': True, 'error_list': str(err) }


    @staticmethod
    def normalize_decimals(rows):
        normalized = []
        for row in rows:
            new_row = []
            for value in row:
                if isinstance(value, Decimal) and value == 0:
                    exp = value.as_tuple().exponent
                    if exp < -6:
                        value = value.quantize(Decimal('1e-6'))
                new_row.append(value)
            normalized.append(tuple(new_row))
        return normalized


    @staticmethod
    def run_sql_query(database = None, query = None, destinationDB = None):
        try:
            cnx = DuckdbUtil.get_connection_for(f'{database}')
            if(destinationDB):
                cnx.execute(f"SET schema='{destinationDB}'")
            result = cnx.execute(query).fetchall()
            result = Workspace.normalize_decimals(result)

            fields = query.lower().split('from')[0].split('select', 1)[1]
            if fields.strip() == '*':
                fields = [field[0].lower().split(' as ')[1].strip() if ' as ' in field[0].lower() else field[0] for field in cnx.description]
                fields = ','.join(fields)

            return { 'result': result, 'fields': fields }
        
        except duckdb.BinderException as err:
            logging.error(f'Error while running query: {query}')
            logging.error(str(err))
            return { 'error': True, 'result': str(err), 'code': 'err' }
                    
        except duckdb.IOException as err:

            logging.error(f'Error while accessing the DB: query: {query}')
            logging.error(str(err))
            return { 'error': True, 'result': str(err), 'code': 'err' }
        
        except Exception as err:

            logging.error(f'Error while running query: {query}')
            logging.error(str(err))
            return { 'error': True, 'result': str(err), 'code': 'err' }
    
    
    @staticmethod
    def get_tables_and_field(database = None, where = None, user = None):
        try:
            cnx = DuckdbUtil.get_connection_for(f'{database}')
            cursor = cnx.cursor()
            where_clause = f'WHERE {where}' if where is not None else ''

            query = f"SELECT DISTINCT \
                    t.table_name, \
                    t.schema_name, \
                    column_name, \
                    data_type \
                FROM duckdb_tables t \
                JOIN duckdb_columns c ON t.table_name = c.table_name \
                {where_clause} \
                ORDER BY t.schema_name, t.table_name, column_name"
            
            return { 'tables': cursor.execute(query) }
        except duckdb.IOException as err:
            if not(user in Workspace.duckdb_open_errors):
                Workspace.duckdb_open_errors[user] = []

            Workspace.duckdb_open_errors[user].append(str(err))
            return { 'error': True, 'error_list': Workspace.duckdb_open_errors[user] }
    

    @staticmethod
    def update_socket_id(namespace, new_sock_id, user):
        try:
            if(DuckdbUtil.workspace_table_exists('socket_connection') == False):
                DuckdbUtil.create_socket_conection_table()
            DuckdbUtil.migrate_socket_conection_table()

            cnx = DuckdbUtil.get_workspace_db_instance()
            cursor = cnx.cursor()
            query = f"INSERT INTO socket_connection (namespace,socket_id,user) VALUES ('{namespace}', '{new_sock_id}', '{user}')\
                      ON CONFLICT (namespace,user) \
                      DO UPDATE SET namespace = EXCLUDED.namespace, user = EXCLUDED.user, socket_id = EXCLUDED.socket_id;"
            
            cursor.execute(query)
            cursor.execute('CHECKPOINT')

        except Exception as err:
            logging.error({ 'error': True, 'error_list': str(err) })
    

    @staticmethod
    def update_namespace_alias(namespace, new_alias):
        try:
            table = 'namespace'
            if(DuckdbUtil.workspace_table_exists(table) == False):
                DuckdbUtil.create_namespace_alias_table()

            cnx = DuckdbUtil.get_workspace_db_instance()
            cursor = cnx.cursor()
            query = f"INSERT INTO {table} (namespace_id,namespaces_alias) VALUES ('{namespace}', '{new_alias}')\
                      ON CONFLICT (namespace_id) \
                      DO UPDATE SET namespace_id = EXCLUDED.namespace_id, namespaces_alias = EXCLUDED.namespaces_alias;"
            cursor.execute(query)
            cursor.execute('CHECKPOINT')

        except duckdb.IOException as err:
            print({ 'error': True, 'error_list': str(err) })
    

    def parse_time_to_minutes(time_str: str) -> int:
        clean_str = str(time_str).strip()
        if ":" in clean_str:
            hours, minutes = map(int, clean_str.split(":"))
            return (hours * 60 + minutes) % 1440
        raise ValueError(f"Expected 'HH:MM' daily time format, got '{time_str}'.")


    def _validate_interval_schedule(table, db, ppline_name, namespace):
        check_interval_sql = f"SELECT time FROM {table} WHERE ppline_name = ? AND namespace = ? LIMIT 1"
        conflict = db.execute(check_interval_sql, [ppline_name, namespace]).fetchone()

        if conflict:
            return {
                'error': True, 'type': 'INTERVAL_LIMIT_EXCEEDED',
                'message': (
                    f"Schedule creation blocked: An existing schedule ('{conflict[0]}') "
                    f"already exists for '{ppline_name}' under namespace '{namespace}'. "
                    f"Interval schedules cannot be added alongside existing schedules."
                )
            }
        return None


    def _validate_daily_schedule(table, db, ppline_name, namespace, time_str):
        try:
            new_time_min = Workspace.parse_time_to_minutes(time_str)
        except ValueError:
            return { 'error': True, 'message': f"Invalid time format: '{time_str}'. Daily schedules must use 'HH:MM' format." }

        check_daily_sql = f"""
            SELECT time FROM {table} WHERE ppline_name = ? AND namespace = ? AND time LIKE '%:%'
            AND LEAST(
                ABS((TRY_CAST(SPLIT_PART(time, ':', 1) AS INT) * 60 + TRY_CAST(SPLIT_PART(time, ':', 2) AS INT)) - ?),
                1440 - ABS((TRY_CAST(SPLIT_PART(time, ':', 1) AS INT) * 60 + TRY_CAST(SPLIT_PART(time, ':', 2) AS INT)) - ?)
            ) < 15
        """
        conflicts = db.execute(check_daily_sql, [ppline_name, namespace, new_time_min, new_time_min]).fetchall()

        if conflicts:
            conflict_times = [row[0] for row in conflicts]
            return {
                'error': True, 'type': 'VALIDATION_OVERLAP_ERROR',
                'message': (
                    f"Schedule creation blocked: Existing fixed daily schedule found at {', '.join(conflict_times)}. "
                    f"Daily time schedules for '{ppline_name}' must be at least 15 minutes apart."
                ),
                'details': { 'requested_time': time_str, 'conflicting_schedules': conflict_times, 'min_required_gap': 15 }
            }
        return None


    def handle_pipeline_schedule(payload, namespace, ppline_name, polling = False):
        
        import json
        from services.workspace.Workspace import _run_async

        settings = payload['settings']

        if settings.get('type') == 'bucket-hook':
            Workspace.handle_hook_listener_sched(settings.get('bucketUrl'), namespace, ppline_name, polling)
            Workspace.create_ppline_schedule(ppline_name, json.dumps(settings), namespace, 'FolderListen', None, None)
            return

        _type, periodicity, time = settings['type'], settings['periodicity'], settings.get('time')

        if ((_type not in ['min','hour']) and periodicity != 'daily')\
            and not(settings['operational'] == True and settings['type'] == 'sec'):
                raise RuntimeError('Invalid schedule settings')
        
        try: int(time)
        except:
            try: int(str(time).replace(':','')) and str(time).split(':')[1]
            except: ...

        result = Workspace.create_ppline_schedule(ppline_name, json.dumps(settings), namespace, _type, periodicity, time)
        file_path = f'{namespace}/{ppline_name}'

        if not('operational' in settings): settings['operational'] =  False

        if(settings['operational'] == True): 
            from node_mapper.SourceMapper import SourceMapper
            file_path = f'{SourceMapper.operational}/{file_path}'

        tag_name = f'{namespace}_{ppline_name}_{str(time).replace(':','')}'
        schedule.clear(tag_name)
        Workspace.schedule_jobs[file_path] = True
        
        if result.get('error', False) == False\
            or (settings['operational'] == True and settings['type'] == 'sec'):
            if periodicity == 'daily':
                schedule.every().day.at(time).do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, namespace, sched_time=time).tag(tag_name)
            else:
                if(_type == 'min'):
                    schedule.every(int(time)).minutes.do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, namespace, sched_time=time).tag(tag_name)
                if(_type == 'hour'):
                    schedule.every(int(time)).hours.do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, namespace, sched_time=time).tag(tag_name)
                if(_type == 'sec'):
                    schedule.every(int(time)).seconds.do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, namespace, sched_time=time).tag(tag_name)

        schedule.every(20).seconds.do(lambda: logging.info(f'Preparing to run job for {file_path} pipeline')).tag(f'{tag_name}-tracinglog')
        logging.info(f'Schedule a job for {file_path} to happen {periodicity} {time} {_type}')
        schedule.run_pending()

        return result


    def create_ppline_schedule(ppline_name, schedule_settings, namespace, type, periodicity, time, stage_storage=None):
        try:
            table = 'ppline_schedule'
            db = DuckdbUtil.get_workspace_db_instance().cursor()

            if not DuckdbUtil.workspace_table_exists(table):
                DuckdbUtil.create_ppline_schedule_table()

            time_str = str(time).strip() 
            is_interval = ":" not in time_str

            validation_error = (
                Workspace._validate_interval_schedule(table, db, ppline_name, namespace)
                if is_interval
                else Workspace._validate_daily_schedule(table, db, ppline_name, namespace, time_str)
            )

            if validation_error: return validation_error

            insert_sql = f"""
                INSERT INTO {table} (ppline_name, schedule_settings, namespace, type, periodicity, time, stage_storage)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """
            db.execute(insert_sql, [ppline_name, schedule_settings, namespace, type, periodicity, time_str, stage_storage])
            db.execute('CHECKPOINT')

            return {
                'error': False, 'message': 'Pipeline schedule created successfully.',
                'data': {
                    'ppline_name': ppline_name, 'namespace': namespace, 'time': time_str, 
                    'all_schedules': Workspace.get_ppline_schedule(namespace, ppline_name)
                }
            }

        except duckdb.Error as err:
            return {'error': True, 'type': 'DATABASE_ERROR', 'message': f"Database error: {str(err)}"}
        except Exception as err:
            return {'error': True, 'type': 'UNEXPECTED_ERROR', 'message': f"Unexpected error: {str(err)}"}

    
    def handle_hook_listener_sched(folder_path, namespace, pipeline, polling = False):
        from utils.pipeline.ListenFolderHandler import start_watch_for_pipeline
        start_watch_for_pipeline(folder_path, namespace, pipeline, polling=polling)


    @staticmethod
    def save_landingzone(path):
        try:
            table = 'landing_zone'
            if(DuckdbUtil.workspace_table_exists(table) == False):
                DuckdbUtil.create_landingzone_table()
            cursor = DuckdbUtil.get_workspace_db_instance().cursor()

            if(Workspace.get_landingzone()):
                cursor.execute(f"UPDATE {table} SET path = '{path}'")
            else:
                cursor.execute(f"INSERT INTO {table} (path) VALUES ('{path}')")
            cursor.execute('CHECKPOINT')

        except duckdb.IOException as err:
            print({ 'error': True, 'error_list': str(err) })
    

    @staticmethod
    def get_landingzone():
        try:
            if(DuckdbUtil.workspace_table_exists('landing_zone') == False):
                DuckdbUtil.create_landingzone_table()
            result = DuckdbUtil.get_workspace_db_instance().cursor().execute(f"SELECT path FROM landing_zone")
            return result.fetchone()

        except duckdb.IOException as err:
            print({ 'error': True, 'error_list': str(err) })


    @staticmethod
    def del_ppline_schedule(namespace, pipeline, id = None, time = None, archive = False):

        try:
            if archive == False:
                query = f"DELETE FROM ppline_schedule WHERE id = ?"
                DuckdbUtil.get_workspace_db_instance().execute(query, [id])
                tag_name = f'{namespace}_{pipeline}_{str(time).replace(':','')}'
                schedule.clear(tag_name)
            else:
                query = f"DELETE FROM ppline_schedule WHERE ppline_name = ? AND namespace = ?"
                DuckdbUtil.get_workspace_db_instance().execute(query, [pipeline, namespace])
            result = Workspace.get_ppline_schedule(namespace,pipeline)
            return result
        except Exception as err:
            return { 'error': True, 'result': str(err) } 


    @staticmethod
    def get_ppline_schedule(namespace = None, ppline = None, suffixed = True):

        field_names_path = [
            's.id','s.ppline_name','s.schedule_settings','s.namespace',
            's.type','s.periodicity','s.time', 'MAX(s.last_run) OVER() as last_run', 's.is_paused', 
            'm.reference_pipeline', 'm.pipeline'
        ]

        from utils.metastore.PipelineMedatata import PipelineMedatata
        # creates a pointer reference for the pipeline_metadata table in lancedb so Duckdb can query it
        pipeline_metadata = PipelineMedatata._get_table().to_arrow()

        try:
            table = 'ppline_schedule'
            if(DuckdbUtil.get_workspace_db_instance() == None): return
            if(DuckdbUtil.workspace_table_exists(table) == False):
                DuckdbUtil.create_ppline_schedule_table()

            where = f"WHERE m.namespace = '{namespace}'" if namespace != None else ''
            where = f"{where} AND s.ppline_name = '{ppline}'" if ppline != None else where


            cnx = DuckdbUtil.get_workspace_db_instance()
            query = f"""
                SELECT DISTINCT ON (s.id)
                    {','.join(field_names_path)} FROM {table} s RIGHT JOIN pipeline_metadata m ON s.ppline_name = m.pipeline {where}
                ORDER BY s.id ASC, s.last_run DESC
            """
            result = cnx.execute(query).fetch_df().to_dict(orient='records')
            #final_data = []
            final_data_map = {}

            if ppline: return result

            if(len(result)):
                for row in result:
                    ppline_name = row['ppline_name'] if row['ppline_name'] else row['pipeline']
                    #final_data.append({ f'{ppline_name}${}: row})
                    if suffixed == False:
                        final_data_map[f'{ppline_name}'] = row
                    else:
                        final_data_map[f'{ppline_name}^{row['time']}'] = row

            return { 'data': final_data_map, 'error': False }

        except duckdb.IOException as err:
            print({ 'error': True, 'error_list': err })
            return { 'error': True, 'error_list': err }
    

    @staticmethod
    def alias_name_space(namespace, new_sock_id):
        try:
            if(DuckdbUtil.namespace_db_exists() == False):
                DuckdbUtil.create_namespace_alias()

            cnx = DuckdbUtil.get_workspace_db_instance()
            cursor = cnx.cursor()
            query = f"INSERT INTO namespace (namespace_id,alias) VALUES ('{namespace}', '{new_sock_id}')\
                      ON CONFLICT (namespace_id) DO UPDATE SET namespace_id = EXCLUDED.namespace_id, alias = EXCLUDED.alias;"
            cursor.execute(query)
            cursor.execute('CHECKPOINT')

        except duckdb.IOException as err:
            print({ 'error': True, 'error_list': err })

    schedule_jobs = dict()        


    @staticmethod
    def get_oracle_dn(hostname, port):
        from utils.SQLDatabase import SQLConnection
        return SQLConnection.get_oracle_dn(hostname, port)


    @staticmethod
    def schedule_pipeline_job(
        namespace = None, 
        ppline=None, 
        immediate=False, 
        exec_id=None, 
        user=None,
        source_storage=None
    ):
        from utils.app_util import is_main_instance
        if not(is_main_instance()): return
        
        result = Workspace.get_ppline_schedule(namespace, ppline)
        if(result == None): return
        schedules = {}
        if type(result) == list:
            schedules = { f'{ppline}^{rec.get('time')}': rec for rec in result }

        elif result['error'] != True:
            schedules = result['data'] if 'data' in result else {}
            schedules = schedules
        
        if len(list(schedules.items())) >= 0 and immediate:
            logging.info(f'Manual Run - In the schedule Job With {len(list(schedules.items()))} and {immediate}')
            file_path = f'{namespace}/{ppline}'
            _run_async(DltPipeline.run_pipeline_job_sync, file_path, namespace, exec_id=exec_id, user=user,source_storage=source_storage)
            
        else:
            from node_mapper.SourceMapper import SourceMapper
            for ppline_name, sched in schedules.items():
                is_paused = sched.get('is_paused')
                ppline_name = ppline_name.split('^')[0]
                if (is_paused == 'paused' and immediate == False) or sched.get('time') == None: continue

                _namespace = sched.get('namespace')
                _type = sched.get('type')
                periodicity = sched.get('periodicity')
                time = sched.get('time')
                file_path = f'{_namespace}/{ppline_name}'
                tag_name = f'{_namespace}_{ppline_name}_{str(time).replace(':','')}'
                
                settings = json.loads(sched.get('schedule_settings', {}))
                if(settings.get('operational') == True and settings.get('bucketUrl')):
                    # Only executes this flow in case it's folder listening
                    if(settings.get('type')):
                        Workspace.handle_hook_listener_sched(settings.get('bucketUrl'), _namespace, ppline_name, settings.get('polling'))
                        continue
                    
                    file_path = f'{SourceMapper.operational}/{file_path}'

                if periodicity == 'daily':
                    schedule.every().day.at(time).do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, _namespace, sched_time=time).tag(tag_name)
                else:
                    time = int(time)
                    if(Workspace.schedule_jobs.get(file_path,None) != True):
                        if(_type == 'min'):
                            schedule.every(time).minutes.do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, _namespace, sched_time=time).tag(tag_name)
                        if(_type == 'hour'):
                            schedule.every(time).hours.do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, _namespace, sched_time=time).tag(tag_name)
                        if(_type == 'sec'):
                            file_path = f'{SourceMapper.operational}/{file_path}'
                            schedule.every(int(time)).seconds.do(_run_async, DltPipeline.run_pipeline_job_sync, file_path, namespace, sched_time=time).tag(tag_name)

                        logging.info(f'Schedule a job for {file_path} to happen {periodicity} {time} {_type}')
                        Workspace.schedule_jobs[file_path] = True

        
    @staticmethod
    def get_code_path():
        root_dir = str(Path(__file__).parent).replace('src/services/workspace', '')
        return f'{root_dir}/destinations/code'


    @staticmethod
    def get_duckdb_path_on_ppline():
        # Get absolute path to backend directory
        root_dir = str(Path(__file__).parent.parent.parent.parent)
        return f'{root_dir}/destinations/duckdb'


    @staticmethod
    def get_ppline_path():
        root_dir = str(Path(__file__).parent).replace('src/services/workspace','destinations')
        return f'{root_dir}/pipeline'
    

    @staticmethod
    def remove_code_file(file):
        os.remove(file)


def extract_type(text):

    _, sep, content = text.partition('(')
    if not sep:
        return text
    return content.partition(')')[0]

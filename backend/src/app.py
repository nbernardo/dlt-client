from pathlib import Path
import sys
from utils.env_util import set_env
import os

proj_folder = Path(__file__).parent
set_env(proj_folder)

from flask import Flask, request
from flask_cors import CORS
from flask_socketio import emit
from controller.RequestContext import socketio, origins
from controller.pipeline import pipeline, BasePipeline
from controller.workspace import workspace, call_scheduled_job
from controller.logs import logs
from controller.file_upload import upload, BaseUpload
from controller.data_catalog import datacatalog
from controller.bi_controller import bi_controller
from controller.user_management import user_management
from controller.operation_controller import template
from services.exposee.main import duckdb_bridge
from utils.app_util import add_app_custom_handlers

from services.workspace.SecretManager import SecretManager
from utils.duckdb_util import DuckdbUtil
from utils import database_secret
from utils.SQLDatabase import SQLDatabase
from os import getenv as env
from utils.cache_util import DuckDBCache
from utils.logging.log_processor import setup_logging

BaseUpload.upload_folder = str(Path(__file__).parent.parent)+'/dbs/files'
BasePipeline.folder = str(Path(__file__).parent.parent)+'/destinations'
DuckdbUtil.workspacedb_path = str(Path(__file__).parent.parent)+'/dbs/files'
sys.path.insert(0, proj_folder/'node_mapper/')

app = Flask(__name__)
app.debug = True
app.config['SECRET_KEY'] = 'hash#123098'

CORS(app, origins=origins, supports_credentials=True)
socketio.init_app(app)

@socketio.on('connect', namespace='/pipeline')
def on_connect():
    emit('connected', {'sid': request.sid}, to=request.sid)
    socketio.sleep(0)


app.register_blueprint(pipeline)
app.register_blueprint(workspace)
app.register_blueprint(upload)
app.register_blueprint(datacatalog)
app.register_blueprint(bi_controller)
app.register_blueprint(user_management)
app.register_blueprint(duckdb_bridge)
app.register_blueprint(template)
add_app_custom_handlers(app)

# Hot reload runs the app as two processes, and DuckDB takes an exclusive lock on
# backend/dbs/*.duckdb, so the second one cannot open it. Set USE_RELOADER=0 to
# serve from a single process instead. Unset, the behaviour is unchanged.
use_reloader = env('USE_RELOADER', '1') not in ('0', 'false', 'False')

# With the reloader on, only the reloaded child process does the heavy startup.
if os.environ.get("WERKZEUG_RUN_MAIN") == "true" or not use_reloader:
    app.register_blueprint(logs)
    call_scheduled_job(app)
    setup_logging(app)
    DuckDBCache.connect()
    DuckdbUtil.initialize_logging_tables()

SecretManager.connect_to_vault()
SecretManager.db_secrete_obj = database_secret
SQLDatabase.secret_manager = SecretManager

# For production setup, the service port needs to be blocked in firewall level to prevent internet access
# If it's trunning on top of Docker, consult the documentation to know how to block the port properly:
#    - https://docs.docker.com/engine/network/packet-filtering-firewalls/
port=os.environ.get('PORT',8000)
os.environ.setdefault('PORT', str(port))
socketio.run(app, host="0.0.0.0", port=port, allow_unsafe_werkzeug=True,
             use_reloader=use_reloader)
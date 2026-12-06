from services.email.SimpleAPIMailer import SimpleAPIMailer
from os import getenv as env
#from controller.RequestContext import RequestContext
from datetime import datetime

def operation_success_email(context, msg: str = None):
    from internationalization.email import labels

    intl = labels[env('APP_LANG')]
    sbjct_prfix = intl['SBJCT_PREFX']
    sbjct_sffix = intl['SBJCT_SFFIX']
    subject = f'{sbjct_prfix} e2e-Data Operation Pipeline ({context.pipeline_name}) {sbjct_sffix}'

    content = None
    if msg:
        content = msg
    else:
        content = intl['PPLINE_OPER_SUCCESS_TXT']\
            .replace('{pp_name}', context.pipeline_name)\
            .replace('{sdate}', context.start_time)\
            .replace('{tstamp}', str(datetime.now()))
        
        if context.operational_metadata.success_msg:
            content = content.replace('{success}', context.operational_metadata.success_msg)

    receiver_email, receiver_name = env('PPLINE_RESULT_EMAIL'), env('PPLINE_RESULT_EMAIL_RCVR')
    SimpleAPIMailer.send_email(receiver_email, receiver_name, content, subject)
# from datetime import datetime
# from utils.model_parser import model_parser
# import pytz

# tz = pytz.timezone("Asia/Taipei")
def format_massage(context, **kwargs):
    local_dt = context.get('execution_date')
    utc_dt = local_dt.in_timezone('UTC')
    tw_dt  = local_dt.in_timezone('Asia/Taipei')
    options = {
            'icon' : ':large_blue_circle:',
            'title': '[not provided]'
        }
    options.update(kwargs)
    slack_msg = """
    ==================================================-
    {icon} *{title}*
    ==================================================
    *Task*: {task}
    *Dag*: {dag}
    *Execution Time(UTC):*: {execution_date}
    *Execution Time(TW):*: {tw_dt}
    *Log Url*: {log_url}
    *error_message*: {error_message}
    """.format(
        icon=options['icon'],
        title=options['title'],
        task=context.get('task_instance').task_id,
        dag=context.get('task_instance').dag_id,
        execution_date=local_dt.strftime('%Y%m%d %H:%M:%S'),
        tw_dt=tw_dt.strftime('%Y%m%d %H:%M:%S'),
        log_url=context.get('task_instance').log_url,
        error_message=context.get('exception') if 'exception' in context else 'No exception'
    )
    return slack_msg
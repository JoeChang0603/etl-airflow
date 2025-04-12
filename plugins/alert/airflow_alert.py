from alert.slack_bot import SlackBot

class AirflowAlert(object):
    def __init__(self, channel: str):
        
        if channel == 'slack':
            SLACK_CONN_ID='slack_report'
            USERNAME = 'airflow'
            self.bot = SlackBot(SLACK_CONN_ID,USERNAME)

    def on_success_callback(self, context):
        self.bot.post_info(context,title="Failed Task Alert")

    def on_failure_callback(self, context):
        self.bot.post_alert(context,title="Failed Task Alert")

    def on_retry_callback(self, context):
        self.bot.post_warning(context,title="Retry Task Alert")

# class AirflowAlert(object):

#     SLACK_CONN_ID='slack_report'
#     USERNAME = 'airflow'
#     bot = SlackBot(SLACK_CONN_ID,USERNAME)

#     @staticmethod
#     def on_success_callback(context):
#         AirflowAlert.bot.post_info(context,title="Failed Task Alert")
#     @staticmethod
#     def on_failure_callback(context):
#         AirflowAlert.bot.post_alert(context,title="Failed Task Alert")

#     @staticmethod
#     def on_retry_callback(context):
#         AirflowAlert.bot.post_warning(context,title="Retry Task Alert")
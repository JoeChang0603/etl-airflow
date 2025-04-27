from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from plugins.alert.message import format_message


class SlackBot:
    def __init__(self, conn_id, username):
        self.conn_id = conn_id
        self.username = username

    def post_message(self, context, message):
        slack_alert = SlackWebhookOperator(
            task_id="slack_alert",
            slack_webhook_conn_id=self.conn_id,
            # webhook_token=self.token,
            message=message,
            username=self.username,
        )
        return slack_alert.execute(context=context)

    def post_alert(self, context, **kwargs):
        kwargs["icon"] = ":red_circle:"
        message = format_message(context, **kwargs)
        return self.post_message(context, message)

    def post_info(self, context, **kwargs):
        kwargs["icon"] = ":large_green_circle:"
        message = format_message(context, **kwargs)
        return self.post_message(context, message)

    def post_warning(self, context, **kwargs):
        kwargs["icon"] = ":large_orange_circle:"
        message = format_message(context, **kwargs)
        return self.post_message(context, message)

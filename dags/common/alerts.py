"""
Alerting utilities for DAG failures
"""
import requests
from airflow.models import Variable
import logging

logger = logging.getLogger(__name__)


def send_slack_alert(context):
    """
    Send Slack alert on task failure.

    Usage in DAG:
        default_args = {
            'on_failure_callback': send_slack_alert,
        }
    """
    # Get Slack webhook from Airflow Variables
    webhook_url = Variable.get("slack_webhook_url", default_var=None)

    if not webhook_url:
        logger.warning("⚠️ slack_webhook_url not set - skipping alert")
        return

    # Extract context info
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    log_url = context['task_instance'].log_url
    exception = context.get('exception', 'Unknown error')

    # Format Slack message
    message = {
        "text": f"🔴 *Airflow Task Failed*",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "🔴 Airflow Task Failed"
                }
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*DAG:*\n{dag_id}"},
                    {"type": "mrkdwn", "text": f"*Task:*\n{task_id}"},
                    {"type": "mrkdwn", "text": f"*Time:*\n{execution_date}"},
                    {"type": "mrkdwn", "text": f"*Error:*\n```{str(exception)[:200]}```"}
                ]
            },
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "View Logs"},
                        "url": log_url
                    }
                ]
            }
        ]
    }

    try:
        response = requests.post(webhook_url, json=message, timeout=10)
        if response.status_code == 200:
            logger.info("✅ Slack alert sent")
        else:
            logger.error(f"❌ Slack alert failed: {response.status_code}")
    except Exception as e:
        logger.error(f"❌ Failed to send Slack alert: {e}")

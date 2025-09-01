import requests
import json
from airflow.hooks.base import BaseHook

def send_teams_notification(context, status: str):
    """
    Sends a notification to a Microsoft Teams channel using the requests library.
    This method is compatible with any Airflow version.
    """
    try:
        conn = BaseHook.get_connection('msteams_webhook_default')
        webhook_url = conn.host

        dag_run = context.get('dag_run')
        task_instance = context.get('task_instance')
        log_url = task_instance.log_url

        if status.lower() == 'succeeded':
            theme_color = "37EB05" 
            title = f"🙏🏿🙏🏿🙏🏿 DAG Succeeded: {dag_run.dag_id}"
        else:
            theme_color = "EB2A05" 
            title = f"💀💀💀 DAG Failed: {dag_run.dag_id}"

        payload = {
            "@type": "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": theme_color,
            "summary": title,
            "sections": [{
                "activityTitle": title,
                "facts": [
                    {"name": "DAG ID", "value": dag_run.dag_id},
                    {"name": "Run ID", "value": dag_run.run_id},
                    {"name": "Status", "value": status},
                ],
                "markdown": True
            }],
            "potentialAction": [{
                "@type": "OpenUri",
                "name": "View Logs",
                "targets": [{"os": "default", "uri": log_url}]
            }]
        }

        response = requests.post(
            webhook_url,
            json=payload,
            timeout=10
        )
        response.raise_for_status()

    except Exception as e:
        print(f"Error sending Teams notification: {e}")

def on_success_callback(context):
    send_teams_notification(context, status='Succeeded')

def on_failure_callback(context):
    send_teams_notification(context, status='Failed')
from typing import Dict, Any
from slack.web.client import WebClient
import logging
import os
from urllib.parse import quote

logger = logging.getLogger(__name__)        

SLACK_TOKEN = os.environ["SLACK_TOKEN"]
SLACK_CHANNEL = "#test_pp"

client = WebClient(token=SLACK_TOKEN)

def _safe(value: Any, default: str = "N/A") -> str:
    # Trả về chuỗi an toàn để tránh lỗi format khi giá trị bị thiếu.
    if value is None:
        return default
    text = str(value).strip()
    return text or default

def _slack_text(text: str, limit: int = 2900) -> str:
    # Giữ nguyên Slack mrkdwn như <url|label>, chỉ giới hạn độ dài message.
    return text if len(text) <= limit else text[:limit] + "\n... _(truncated)_"

def slack_notification_on_failure(context: Dict):
    """Send a Slack notification when an Airflow task fails."""

    ti = context["task_instance"]
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    # Đọc conf an toàn; chỉ lấy các trường dữ liệu không chứa secret.
    params = {}
    task_run_conf = getattr(getattr(ti, "dag_run", None), "conf", None)
    run_conf = getattr(dag_run, "conf", None)
    if isinstance(task_run_conf, dict):
        params.update(task_run_conf)
    if isinstance(run_conf, dict):
        params.update(run_conf)

    batch_date = params.get("batch_date")
    process_date = params.get("process_date")
    table_name = params.get("table")

    # Tạo link trực tiếp tới DAG/task trên Airflow khi có base URL.
    base_url = os.getenv("AIRFLOW_URL", "").rstrip("/")
    dag_id = _safe(getattr(ti, "dag_id", getattr(dag_run, "dag_id", None)))
    task_id = _safe(getattr(ti, "task_id", None))
    run_id = _safe(getattr(dag_run, "run_id", getattr(ti, "run_id", None)))
    dag_url = f"{base_url}/dags/{quote(dag_id)}/grid" if base_url else ""
    task_url = (
        f"{base_url}/dags/{quote(dag_id)}/grid"
        f"?dag_run_id={quote(run_id, safe='')}"
        f"&task_id={quote(task_id, safe='')}"
        if base_url
        else ""
    )

    # Thông báo lỗi có đủ DAG, task, run, dữ liệu batch và nguyên nhân.
    message = (
        ":red_circle: *Airflow Task Failed*\n\n"
        f"*Environment:* `{os.getenv('AIRFLOW_ENV', 'local')}`\n"
        f"*DAG:* `{dag_id}`"
        f"{' (<' + dag_url + '|Open DAG>)' if dag_url else ''}\n"
        f"*Task:* `{task_id}`"
        f"{' (<' + task_url + '|Open task>)' if task_url else ''}\n"
        f"*Operator:* `{_safe(getattr(ti, 'operator', None))}`\n"
        f"*Owner:* `{_safe(getattr(getattr(ti, 'dag', None), 'owner', None))}`\n"
        f"*Run ID:* `{run_id}`\n"
        f"*Logical Date:* `{_safe(context.get('logical_date'))}`\n"
        f"*Batch Date:* `{_safe(batch_date)}`\n"
        f"*Process Date:* `{_safe(process_date)}`\n"
        f"*Table:* `{_safe(table_name)}`\n"
        f"*Retry:* `{ti.try_number}/{ti.max_tries + 1}`\n"
        f"*State:* `{_safe(ti.state)}`\n"
        f"*Log:* <{ti.log_url}|Open Airflow log>\n"
    )

    # Ghi lại loại lỗi và thông tin exception để tra cứu nhanh.
    if exception:
        exception_text = f"{type(exception).__name__}: {exception}"
        message += f"\n*Error:* \n```{_slack_text(exception_text, 2000)}```"

    try:
        client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=_slack_text(message),
            mrkdwn=True,
        )
    except Exception as e:
        # Slack SDK không phải lúc nào exception cũng có response.
        response = getattr(e, "response", None)
        slack_error = response.get("error") if hasattr(response, "get") else str(e)
        logger.exception("Failed to send Slack notification: %s", slack_error)

def slack_notification_on_success(context):
    dag_run = context["dag_run"]

    # Đọc conf an toàn để tránh gửi các secret có trong toàn bộ conf.
    params = getattr(dag_run, "conf", {}) or {}
    if not isinstance(params, dict):
        params = {}

    # Tạo link trực tiếp tới DAG run khi có Airflow base URL.
    dag_id = _safe(getattr(dag_run, "dag_id", None))
    run_id = _safe(getattr(dag_run, "run_id", None))
    base_url = os.getenv("AIRFLOW_URL", "").rstrip("/")
    dag_url = (
        f"{base_url}/dags/{quote(dag_id)}/grid"
        f"?dag_run_id={quote(run_id, safe='')}"
        if base_url
        else ""
    )

    message = (
        ":white_check_mark: *Airflow DAG Succeeded*\n\n"
        f"*Environment:* `{os.getenv('AIRFLOW_ENV', 'local')}`\n"
        f"*DAG:* `{dag_id}`"
        f"{' (<' + dag_url + '|Open DAG>)' if dag_url else ''}\n"
        f"*Run ID:* `{run_id}`\n"
        f"*Run Type:* `{_safe(getattr(dag_run, 'run_type', None))}`\n"
        f"*Logical Date:* `{_safe(context.get('logical_date'))}`\n"
        f"*Data Interval:* "
        f"`{_safe(context.get('data_interval_start'))}` → "
        f"`{_safe(context.get('data_interval_end'))}`\n"
    )

    # Chỉ gửi các trường ngữ cảnh whitelist; không gửi toàn bộ conf.
    for key in ("batch_date", "process_date", "table"):
        if key in params:
            label = key.replace("_", " ").title()
            message += f"*{label}:* `{_safe(params[key])}`\n"

    # Bổ sung thời gian chạy để đánh giá hiệu năng pipeline.
    start_date = getattr(dag_run, "start_date", None)
    end_date = getattr(dag_run, "end_date", None)
    if start_date and end_date:
        duration = (end_date - start_date).total_seconds()
        message += f"*Duration:* `{duration:.2f}s`\n"

    try:
        client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=_slack_text(message),
            mrkdwn=True,
        )
    except Exception as e:
        # Slack SDK không phải lúc nào exception cũng có response.
        response = getattr(e, "response", None)
        slack_error = response.get("error") if hasattr(response, "get") else str(e)
        logger.exception("Failed to send Slack notification: %s", slack_error)


def slack_notification_on_trigger_failure(context: Dict):
    """Send Slack notification when a child DAG cannot be triggered."""

    ti = context["task_instance"]
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    # Lấy thông tin DAG Master
    master_dag_id = _safe(getattr(ti, "dag_id", None))
    task_id = _safe(getattr(ti, "task_id", None))
    run_id = _safe(getattr(dag_run, "run_id", None))

    # Lấy tên DAG con từ TriggerDagRunOperator
    operator = getattr(ti, "task", None)
    child_dag_id = _safe(
        getattr(operator, "trigger_dag_id", None)
    )

    # Lấy thông tin batch
    params = getattr(dag_run, "conf", {}) or {}
    if not isinstance(params, dict):
        params = {}

    batch_date = params.get("batch_date")
    process_date = params.get("process_date")

    # Tạo link Airflow
    base_url = os.getenv(
        "AIRFLOW_URL", ""
    ).rstrip("/")

    dag_url = (
        f"{base_url}/dags/{quote(master_dag_id)}/grid"
        if base_url else ""
    )

    task_url = (
        f"{base_url}/dags/{quote(master_dag_id)}/grid"
        f"?dag_run_id={quote(run_id, safe='')}"
        f"&task_id={quote(task_id, safe='')}"
        if base_url else ""
    )

    # Xây dựng thông báo
    message = (
        ":warning: *Airflow DAG Trigger Failed*\n\n"
        f"*Environment:* `{os.getenv('AIRFLOW_ENV', 'local')}`\n"
        f"*Master DAG:* `{master_dag_id}`"
        f"{' (<' + dag_url + '|Open DAG>)' if dag_url else ''}\n"
        f"*Child DAG:* `{child_dag_id}`\n"
        f"*Trigger Task:* `{task_id}`"
        f"{' (<' + task_url + '|Open task>)' if task_url else ''}\n"
        f"*Master Run ID:* `{run_id}`\n"
        f"*Logical Date:* `{_safe(context.get('logical_date'))}`\n"
        f"*Batch Date:* `{_safe(batch_date)}`\n"
        f"*Process Date:* `{_safe(process_date)}`\n"
        f"*Retry:* `{ti.try_number}/{ti.max_tries + 1}`\n"
        f"*Task State:* `{_safe(ti.state)}`\n"
    )

    if exception:
        exception_text = (
            f"{type(exception).__name__}: {exception}"
        )
        message += (
            f"\n*Error:*\n"
            f"```{_slack_text(exception_text, 2000)}```"
        )

    try:
        client.chat_postMessage(
            channel=SLACK_CHANNEL,
            text=_slack_text(message),
            mrkdwn=True,
        )
    except Exception as e:
        response = getattr(e, "response", None)
        slack_error = (
            response.get("error")
            if hasattr(response, "get")
            else str(e)
        )
        logger.exception(
            "Failed to send Slack trigger notification: %s",
            slack_error
        )

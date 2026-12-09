"""Email alerts for pipeline runs (SMTP).

Every run in this code location sends one email with subject:

    stg-nhl-ingestion-clickhouse-success   run succeeded, all checks passed
    stg-nhl-ingestion-clickhouse-warning   run succeeded, but some checks warned
    stg-nhl-ingestion-clickhouse-failure   run failed

SMTP settings and the recipient come from .env (SMTP_HOST, SMTP_PORT,
SMTP_USER, SMTP_PASSWORD, ALERT_EMAIL_TO). If any are missing, the email is
skipped with a warning in the sensor log instead of failing.
"""

import os
import smtplib
from datetime import datetime, timezone
from email.message import EmailMessage

import dagster as dg

SUBJECT_PREFIX = "stg-nhl-ingestion-clickhouse"
REQUIRED_SETTINGS = ["SMTP_HOST", "SMTP_PORT", "SMTP_USER", "SMTP_PASSWORD", "ALERT_EMAIL_TO"]


def send_email(status: str, body: str, log) -> None:
    missing = [name for name in REQUIRED_SETTINGS if not os.environ.get(name)]
    if missing:
        log.warning(f"Email not sent; missing settings in .env: {', '.join(missing)}")
        return

    message = EmailMessage()
    message["Subject"] = f"{SUBJECT_PREFIX}-{status}"
    message["From"] = os.environ["SMTP_USER"]
    message["To"] = os.environ["ALERT_EMAIL_TO"]
    message.set_content(body)

    with smtplib.SMTP(os.environ["SMTP_HOST"], int(os.environ["SMTP_PORT"]), timeout=30) as smtp:
        smtp.starttls()
        smtp.login(os.environ["SMTP_USER"], os.environ["SMTP_PASSWORD"])
        smtp.send_message(message)
    log.info(f"Sent {SUBJECT_PREFIX}-{status} email.")


def _fmt_time(ts: float | None) -> str:
    if ts is None:
        return "n/a"
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def build_body(context: dg.RunStatusSensorContext, status: str, details: list[str]) -> str:
    run = context.dagster_run
    stats = context.instance.get_run_stats(run.run_id)
    duration = (
        f"{stats.end_time - stats.start_time:.0f}s"
        if stats.start_time and stats.end_time
        else "n/a"
    )

    materialized = sorted(
        {
            record.event_log_entry.dagster_event.asset_key.to_user_string()
            for record in context.instance.get_records_for_run(
                run_id=run.run_id,
                of_type=dg.DagsterEventType.ASSET_MATERIALIZATION,
            ).records
        }
    )

    lines = [
        f"Status:   {status.upper()}",
        f"Job:      {run.job_name}",
        f"Run ID:   {run.run_id}",
        f"Started:  {_fmt_time(stats.start_time)}",
        f"Finished: {_fmt_time(stats.end_time)}",
        f"Duration: {duration}",
        f"Steps:    {stats.steps_succeeded} succeeded, {stats.steps_failed} failed",
        "",
        "Assets materialized:",
        *([f"  - {key}" for key in materialized] or ["  (none)"]),
    ]
    if details:
        lines += ["", *details]
    lines += ["", f"Run details: http://localhost:3000/runs/{run.run_id}"]
    return "\n".join(lines)


def _check_results(context: dg.RunStatusSensorContext) -> tuple[int, list[str]]:
    """Return (checks passed, descriptions of checks that warned)."""
    passed, warned = 0, []
    for record in context.instance.get_records_for_run(
        run_id=context.dagster_run.run_id,
        of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION,
    ).records:
        evaluation = record.event_log_entry.dagster_event.event_specific_data
        if evaluation.passed:
            passed += 1
        elif evaluation.severity == dg.AssetCheckSeverity.WARN:
            key = evaluation.asset_check_key
            warned.append(f"{key.asset_key.to_user_string()}: {key.name}")
    return passed, warned


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    name="email_on_run_success",
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def email_on_run_success(context: dg.RunStatusSensorContext):
    passed, warned = _check_results(context)
    if warned:
        status = "warning"
        details = [f"Checks: {passed} passed, {len(warned)} warned:"] + [f"  - {w}" for w in warned]
    else:
        status = "success"
        details = [f"Checks: {passed} passed, 0 warned."]
    send_email(status, build_body(context, status, details), context.log)


@dg.run_failure_sensor(
    name="email_on_run_failure",
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def email_on_run_failure(context: dg.RunFailureSensorContext):
    details = ["Errors:"]
    for event in context.get_step_failure_events():
        error = event.event_specific_data.error
        while error is not None and error.cause is not None:
            error = error.cause  # report the root cause, not Dagster's wrapper
        message = error.message.strip() if error else "unknown error"
        details.append(f"  - step {event.step_key}: {message[:500]}")
    if len(details) == 1:
        details.append(f"  - {context.failure_event.message}")
    send_email("failure", build_body(context, "failure", details), context.log)

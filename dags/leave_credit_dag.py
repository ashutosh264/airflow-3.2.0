"""
Multi-tenant Leave Credit DAG Factory
======================================
Generates one DAG per schedule entry in the Airflow Variable ``leave_credit_schedules``.
Each DAG dynamically maps tasks across all active tenants from the
``tenant_registry`` Airflow Variable.

Schedule Variable format (JSON array)::

    [
      {"id": "monthly",   "frequency": "MONTHLY",   "cron": "0 0 1 * *"},
      {"id": "yearly",    "frequency": "YEARLY"},
      {"id": "quarterly", "frequency": "QUARTERLY", "cron": "0 0 1 1,4,7,10 *"}
    ]

Tenant registry Variable format (JSON array)::

    [
      {"id": "acme", "name": "Acme Corp",
       "base_url": "https://hrms-acme.example.com",
       "api_key": "secret", "active": true}
    ]

YEARLY schedules derive their cron from the ``org_leave_year`` Airflow Variable:
  {"start_month": 6, "start_day": 1}   -->  cron "0 0 1 6 *"
If ``org_leave_year`` is not set, defaults to Jan 1 (cron "0 0 1 1 *").
A yearly entry MAY include an explicit "cron" to override this.

To add a new schedule, update the Airflow Variable -- a new DAG appears automatically.
Each DAG is fully idempotent; safe to re-run or backfill.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task, task_group
from airflow.models import Variable

from utils.hrms_api import TenantClient

log = logging.getLogger(__name__)

DAG_OWNER = "airflow"
DEFAULT_ARGS = {
    "owner": DAG_OWNER,
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=30),
}


# ---------------------------------------------------------------------------
# Schedule helpers (run at DAG-parse time)
# ---------------------------------------------------------------------------

def _get_org_leave_year() -> dict:
    """Read org leave year from Airflow Variable. Falls back to Jan 1."""
    try:
        raw = Variable.get("org_leave_year", default_var=None)
        if raw:
            return json.loads(raw)
    except Exception:
        log.warning("Could not load org_leave_year variable, defaulting to Jan 1")
    return {"start_month": 1, "start_day": 1}


def _yearly_cron(org_year: dict) -> str:
    return f"0 0 {org_year['start_day']} {org_year['start_month']} *"


def _load_schedules() -> list[dict]:
    org_year = _get_org_leave_year()

    default_schedules = [
        {"id": "monthly", "frequency": "MONTHLY", "cron": "0 0 1 * *"},
        {"id": "yearly", "frequency": "YEARLY", "cron": _yearly_cron(org_year)},
    ]

    try:
        raw = Variable.get("leave_credit_schedules", default_var=None)
        if raw:
            schedules = json.loads(raw)
            for s in schedules:
                if s["frequency"] == "YEARLY" and "cron" not in s:
                    s["cron"] = _yearly_cron(org_year)
            return schedules
    except Exception:
        log.warning("Could not load leave_credit_schedules variable, using defaults")

    return default_schedules


# ---------------------------------------------------------------------------
# DAG Factory
# ---------------------------------------------------------------------------

def _create_dag(schedule_config: dict) -> None:
    dag_id = f"leave_credit_{schedule_config['id']}"
    frequency = schedule_config["frequency"]
    cron = schedule_config["cron"]
    include_carryforward = frequency == "YEARLY"

    @dag(
        dag_id=dag_id,
        default_args=DEFAULT_ARGS,
        description=f"Multi-tenant leave crediting ({frequency})",
        schedule=cron,
        start_date=datetime(2025, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["leave", "crediting", "multi-tenant", frequency.lower()],
    )
    def leave_credit_flow():

        @task
        def load_active_tenants() -> list[dict]:
            raw = Variable.get("tenant_registry", default_var="[]")
            tenants = [t for t in json.loads(raw) if t.get("active", True)]
            if not tenants:
                log.warning("No active tenants found in tenant_registry")
            else:
                log.info("Loaded %d active tenant(s): %s",
                         len(tenants), [t["id"] for t in tenants])
            return tenants

        @task_group(group_id="process_tenant")
        def process_tenant(tenant: dict):

            @task
            def fetch_pending_credits(tenant_cfg: dict) -> dict:
                client = TenantClient(tenant_cfg["base_url"], tenant_cfg["api_key"])
                pending = client.get_pending_credits(frequency)
                log.info("[%s] Pending %s credits: %d",
                         tenant_cfg["id"], frequency, len(pending))
                return {
                    "tenant_id": tenant_cfg["id"],
                    "tenant_cfg": tenant_cfg,
                    "pending": pending,
                }

            @task
            def credit_leaves(data: dict) -> dict:
                tenant_cfg = data["tenant_cfg"]
                pending = data["pending"]
                tenant_id = data["tenant_id"]

                if not pending:
                    log.info("[%s] No pending credits to process", tenant_id)
                    return {"tenant_id": tenant_id, "credited": 0,
                            "skipped": 0, "total": 0}

                client = TenantClient(tenant_cfg["base_url"], tenant_cfg["api_key"])
                credited = 0
                skipped = 0

                for item in pending:
                    result = client.credit_leave({
                        "employee_id": item["employee_id"],
                        "leave_type_id": item["leave_type_id"],
                        "amount": float(item["accrual_amount"]),
                        "period_start": item["period_start"],
                        "period_end": item["period_end"],
                        "triggered_by": "SCHEDULER",
                    })
                    if result.get("already_credited"):
                        skipped += 1
                    else:
                        credited += 1

                summary = {"tenant_id": tenant_id, "credited": credited,
                           "skipped": skipped, "total": len(pending)}
                log.info("[%s] Credit summary: %s", tenant_id, summary)
                return summary

            @task
            def log_credit_summary(summary: dict) -> dict:
                log.info(
                    "[%s] LEAVE CREDIT COMPLETE -- Credited: %d | Skipped: %d | Total: %d",
                    summary["tenant_id"], summary["credited"],
                    summary["skipped"], summary["total"],
                )
                return summary

            fetched = fetch_pending_credits(tenant)
            credited = credit_leaves(fetched)
            credit_done = log_credit_summary(credited)

            if include_carryforward:

                @task
                def fetch_pending_carryforward(tenant_cfg: dict) -> dict:
                    client = TenantClient(tenant_cfg["base_url"], tenant_cfg["api_key"])
                    pending = client.get_pending_carryforward()
                    log.info("[%s] Pending carryforward entries: %d",
                             tenant_cfg["id"], len(pending))
                    return {
                        "tenant_id": tenant_cfg["id"],
                        "tenant_cfg": tenant_cfg,
                        "pending": pending,
                    }

                @task
                def process_carryforward(data: dict) -> dict:
                    tenant_cfg = data["tenant_cfg"]
                    pending = data["pending"]
                    tenant_id = data["tenant_id"]

                    if not pending:
                        log.info("[%s] No carryforward entries to process", tenant_id)
                        return {"tenant_id": tenant_id, "carried": 0,
                                "skipped": 0, "total": 0}

                    client = TenantClient(tenant_cfg["base_url"], tenant_cfg["api_key"])
                    carried = 0
                    skipped = 0

                    for item in pending:
                        result = client.carryforward_leave({
                            "employee_id": item["employee_id"],
                            "leave_type_id": item["leave_type_id"],
                            "from_period": item["from_period"],
                            "to_period": item["to_period"],
                            "amount": float(item["balance"]),
                        })
                        if result.get("already_carried_forward"):
                            skipped += 1
                        else:
                            carried += 1

                    summary = {"tenant_id": tenant_id, "carried": carried,
                               "skipped": skipped, "total": len(pending)}
                    log.info("[%s] Carryforward summary: %s", tenant_id, summary)
                    return summary

                @task
                def log_carryforward_summary(summary: dict):
                    log.info(
                        "[%s] CARRYFORWARD COMPLETE -- Carried: %d | Skipped: %d | Total: %d",
                        summary["tenant_id"], summary["carried"],
                        summary["skipped"], summary["total"],
                    )

                cf_data = fetch_pending_carryforward(tenant)
                cf_result = process_carryforward(cf_data)
                log_carryforward_summary(cf_result)
                credit_done >> cf_data

        tenants = load_active_tenants()
        process_tenant.expand(tenant=tenants)

    leave_credit_flow()


for _schedule in _load_schedules():
    _create_dag(_schedule)

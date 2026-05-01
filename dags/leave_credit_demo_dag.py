"""
Leave Credit Demo DAG (Dry Run)
================================
Demonstrates the multi-tenant leave crediting pipeline using hardcoded dummy
data. No API calls, no database -- purely for demo / UI walkthrough purposes.

Trigger manually from the Airflow UI.  The DAG mirrors the real
``leave_credit_*`` DAGs: per-tenant dynamic task mapping with credit and
carryforward phases, but every task operates on in-memory dummy payloads.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta

from airflow.decorators import dag, task, task_group

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Dummy data -- no external dependencies
# ---------------------------------------------------------------------------

DUMMY_TENANTS = [
    {
        "id": "demo-alpha",
        "name": "Alpha Corp",
        "base_url": "N/A",
        "api_key": "N/A",
        "active": True,
    },
    {
        "id": "demo-beta",
        "name": "Beta Inc",
        "base_url": "N/A",
        "api_key": "N/A",
        "active": True,
    },
]

DUMMY_PENDING_CREDITS: dict[str, list[dict]] = {
    "demo-alpha": [
        {
            "employee_id": "emp-a1",
            "leave_type_id": "lt-001",
            "accrual_amount": 1.5,
            "period_start": "2026-05-01",
            "period_end": "2026-05-31",
            "leave_type_name": "Casual Leave",
            "employee_name": "Alice Smith",
        },
        {
            "employee_id": "emp-a2",
            "leave_type_id": "lt-001",
            "accrual_amount": 1.5,
            "period_start": "2026-05-01",
            "period_end": "2026-05-31",
            "leave_type_name": "Casual Leave",
            "employee_name": "Bob Johnson",
        },
        {
            "employee_id": "emp-a1",
            "leave_type_id": "lt-002",
            "accrual_amount": 1.0,
            "period_start": "2026-05-01",
            "period_end": "2026-05-31",
            "leave_type_name": "Sick Leave",
            "employee_name": "Alice Smith",
        },
    ],
    "demo-beta": [
        {
            "employee_id": "emp-b1",
            "leave_type_id": "lt-001",
            "accrual_amount": 2.0,
            "period_start": "2026-05-01",
            "period_end": "2026-05-31",
            "leave_type_name": "Earned Leave",
            "employee_name": "Charlie Lee",
        },
        {
            "employee_id": "emp-b2",
            "leave_type_id": "lt-001",
            "accrual_amount": 2.0,
            "period_start": "2026-05-01",
            "period_end": "2026-05-31",
            "leave_type_name": "Earned Leave",
            "employee_name": "Diana Patel",
        },
    ],
}

DUMMY_PENDING_CARRYFORWARD: dict[str, list[dict]] = {
    "demo-alpha": [
        {
            "employee_id": "emp-a1",
            "leave_type_id": "lt-001",
            "balance": 5.0,
            "carry_forward_limit": 10,
            "from_period": "2025-01-01",
            "to_period": "2026-01-01",
            "leave_type_name": "Casual Leave",
            "employee_name": "Alice Smith",
        },
    ],
    "demo-beta": [
        {
            "employee_id": "emp-b1",
            "leave_type_id": "lt-001",
            "balance": 8.5,
            "carry_forward_limit": 5,
            "from_period": "2025-01-01",
            "to_period": "2026-01-01",
            "leave_type_name": "Earned Leave",
            "employee_name": "Charlie Lee",
        },
        {
            "employee_id": "emp-b2",
            "leave_type_id": "lt-001",
            "balance": 3.0,
            "carry_forward_limit": 5,
            "from_period": "2025-01-01",
            "to_period": "2026-01-01",
            "leave_type_name": "Earned Leave",
            "employee_name": "Diana Patel",
        },
    ],
}


@dag(
    dag_id="leave_credit_demo",
    default_args={
        "owner": "airflow",
        "retries": 0,
        "execution_timeout": timedelta(minutes=5),
    },
    description="Dry-run demo of multi-tenant leave crediting (no API calls)",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["leave", "crediting", "multi-tenant", "demo"],
)
def leave_credit_demo():

    @task
    def load_dummy_tenants() -> list[dict]:
        tenants = [t for t in DUMMY_TENANTS if t.get("active", True)]
        log.info("Loaded %d dummy tenant(s): %s",
                 len(tenants), [t["id"] for t in tenants])
        return tenants

    @task_group(group_id="process_tenant")
    def process_tenant(tenant: dict):

        @task
        def fetch_pending_credits(tenant_cfg: dict) -> dict:
            tenant_id = tenant_cfg["id"]
            pending = DUMMY_PENDING_CREDITS.get(tenant_id, [])
            log.info("[%s] Fetched %d dummy pending credits", tenant_id, len(pending))
            time.sleep(0.5)
            return {
                "tenant_id": tenant_id,
                "tenant_cfg": tenant_cfg,
                "pending": pending,
            }

        @task
        def credit_leaves(data: dict) -> dict:
            tenant_id = data["tenant_id"]
            pending = data["pending"]

            if not pending:
                log.info("[%s] No pending credits to process", tenant_id)
                return {"tenant_id": tenant_id, "credited": 0,
                        "skipped": 0, "total": 0}

            credited = 0
            for item in pending:
                log.info(
                    "[%s] DEMO CREDIT: %s -- %s (%.1f days, %s to %s)",
                    tenant_id, item["employee_name"], item["leave_type_name"],
                    float(item["accrual_amount"]),
                    item["period_start"], item["period_end"],
                )
                credited += 1
                time.sleep(0.2)

            summary = {"tenant_id": tenant_id, "credited": credited,
                       "skipped": 0, "total": len(pending)}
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

        @task
        def fetch_pending_carryforward(tenant_cfg: dict) -> dict:
            tenant_id = tenant_cfg["id"]
            pending = DUMMY_PENDING_CARRYFORWARD.get(tenant_id, [])
            log.info("[%s] Fetched %d dummy carryforward entries",
                     tenant_id, len(pending))
            time.sleep(0.5)
            return {
                "tenant_id": tenant_id,
                "tenant_cfg": tenant_cfg,
                "pending": pending,
            }

        @task
        def process_carryforward(data: dict) -> dict:
            tenant_id = data["tenant_id"]
            pending = data["pending"]

            if not pending:
                log.info("[%s] No carryforward entries to process", tenant_id)
                return {"tenant_id": tenant_id, "carried": 0,
                        "skipped": 0, "total": 0}

            carried = 0
            for item in pending:
                capped = min(float(item["balance"]), item["carry_forward_limit"])
                log.info(
                    "[%s] DEMO CARRYFORWARD: %s -- %s (%.1f days, capped from %.1f, %s -> %s)",
                    tenant_id, item["employee_name"], item["leave_type_name"],
                    capped, float(item["balance"]),
                    item["from_period"], item["to_period"],
                )
                carried += 1
                time.sleep(0.2)

            summary = {"tenant_id": tenant_id, "carried": carried,
                       "skipped": 0, "total": len(pending)}
            log.info("[%s] Carryforward summary: %s", tenant_id, summary)
            return summary

        @task
        def log_carryforward_summary(summary: dict):
            log.info(
                "[%s] CARRYFORWARD COMPLETE -- Carried: %d | Skipped: %d | Total: %d",
                summary["tenant_id"], summary["carried"],
                summary["skipped"], summary["total"],
            )

        fetched = fetch_pending_credits(tenant)
        credited = credit_leaves(fetched)
        credit_done = log_credit_summary(credited)

        cf_data = fetch_pending_carryforward(tenant)
        cf_result = process_carryforward(cf_data)
        log_carryforward_summary(cf_result)
        credit_done >> cf_data

    tenants = load_dummy_tenants()
    process_tenant.expand(tenant=tenants)


leave_credit_demo()

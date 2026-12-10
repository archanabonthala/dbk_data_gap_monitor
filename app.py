"""Data Gap Monitor - Databricks App (Step 3: view status + trigger loads).


The app only READS the status table. The status is calculated by the reconcile job,
which runs when the source/target tables change, on a daily schedule, and as the second
task of the load job.

Page layout:
  1. List of monitored tables with a status summary (click a row to select it).
  2. Month matrix for the selected table: one clickable block per month.
     Clicking a block asks for confirmation, then runs the load job for that month
     (task 1: load the month, task 2: reconcile that month).
  3. Only while a load is running, the app checks the Jobs API (not the warehouse)
     every POLL_SECONDS and refreshes the colours when the run finishes.
"""


import inspect
import os

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

st.set_page_config(page_title="Data Gap Monitor", page_icon="🧩", layout="wide")


def full_width(widget) -> dict:
    """Keyword for a full-width widget that works on old and new Streamlit versions.

    Newer Streamlit: width="stretch". Older Streamlit: use_container_width=True
    (there, `width` is missing or only accepts a number of pixels).
    """
    param = inspect.signature(widget).parameters.get("width")
    if param is not None and isinstance(param.default, str):
        return {"width": "stretch"}
    return {"use_container_width": True}


BUTTON_WIDTH = full_width(st.button)
TABLE_WIDTH = full_width(st.dataframe)

cfg = Config()  # the app's service principal, injected by Databricks Apps
WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]
LOAD_JOB_ID = int(os.environ["LOAD_JOB_ID"])
SCHEMA = os.getenv("GAPFINDER_SCHEMA", "dev_bronze.gapfinder")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "10"))

STATUS_STYLE = {
    "OK":        {"icon": "🟩", "label": "Loaded, matches source"},
    "MISMATCH":  {"icon": "🟨", "label": "Loaded, count differs"},
    "MISSING":   {"icon": "🟥", "label": "No data in target"},
    "NO_SOURCE": {"icon": "⬜", "label": "No data in source"},
}
MONTHS = ["01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11", "12"]
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
FINISHED_STATES = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}

# Load runs this browser session is waiting for: (table, month) -> run_id
st.session_state.setdefault("runs", {})
st.session_state.setdefault("messages", [])


# ---------------------------------------------------------------------------
# Data access (SQL warehouse)
# ---------------------------------------------------------------------------
@st.cache_resource
def get_connection():
    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
        credentials_provider=lambda: cfg.authenticate,
    )


def _execute(query: str, params: dict | None) -> pd.DataFrame:
    with get_connection().cursor() as cursor:
        cursor.execute(query, params or {})
        return cursor.fetchall_arrow().to_pandas()


@st.cache_data(ttl=300, show_spinner=False)
def run_query(query: str, params: dict | None = None) -> pd.DataFrame:
    try:
        return _execute(query, params)
    except Exception:
        # The cached connection can go stale (warehouse stopped, session or token expired).
        # Drop it, open a fresh one and retry once.
        try:
            get_connection().close()
        except Exception:
            pass
        get_connection.clear()
        return _execute(query, params)


def load_table_summary() -> pd.DataFrame:
    return run_query(f"""
        SELECT c.table_name,
               c.source_table,
               c.target_table,
               count_if(s.status = 'OK')        AS ok,
               count_if(s.status = 'MISMATCH')  AS mismatch,
               count_if(s.status = 'MISSING')   AS missing,
               count_if(s.status = 'NO_SOURCE') AS no_source,
               max(s.checked_at)                AS last_checked
        FROM {SCHEMA}.control c
        LEFT JOIN {SCHEMA}.load_status s ON s.table_name = c.table_name
        WHERE c.active
        GROUP BY c.table_name, c.source_table, c.target_table
        ORDER BY c.table_name
    """)


def load_month_status(table_name: str) -> pd.DataFrame:
    return run_query(
        f"""
        SELECT load_month, source_count, target_count, status, checked_at
        FROM {SCHEMA}.load_status
        WHERE table_name = :table_name
        ORDER BY load_month
        """,
        {"table_name": table_name},
    )



# ---------------------------------------------------------------------------
# Jobs (Jobs API - metadata only, does not use the warehouse)
# ---------------------------------------------------------------------------
@st.cache_resource
def get_workspace_client() -> WorkspaceClient:
    return WorkspaceClient()


def start_run(job_id: int, params: dict) -> int:
    waiter = get_workspace_client().jobs.run_now(job_id=job_id, job_parameters=params)
    return waiter.response.run_id


def run_outcome(run_id: int):
    """Return (finished, succeeded, message) for a job run."""
    run = get_workspace_client().jobs.get_run(run_id=run_id)
    state = run.state
    life_cycle = state.life_cycle_state.value if state and state.life_cycle_state else ""
    if life_cycle not in FINISHED_STATES:
        return False, False, life_cycle
    result = state.result_state.value if state.result_state else ""
    return True, result == "SUCCESS", state.state_message or result


def request_load(table_name: str, load_month: str):
    run_id = start_run(LOAD_JOB_ID, {"table_name": table_name, "load_month": load_month})
    st.session_state["runs"][(table_name, load_month)] = run_id
    st.session_state["messages"].append(("info", f"Started loading {table_name} {load_month} (run {run_id})."))


@st.fragment(run_every=f"{POLL_SECONDS}s")
def poll_runs():
    """Checks the load runs this session is waiting for; refreshes the page when one finishes.

    Only called while a load is running (see the page code), so the timer stops by itself
    once every run has finished.
    """
    runs = st.session_state["runs"]
    finished_any = False
    for key, run_id in list(runs.items()):
        try:
            finished, ok, msg = run_outcome(run_id)
        except Exception as exc:  # e.g. run deleted
            finished, ok, msg = True, False, str(exc)
        if not finished:
            continue
        finished_any = True
        del runs[key]
        table, month = key
        if ok:
            st.session_state["messages"].append(("success", f"Load of {table} {month} finished."))
        else:
            st.session_state["messages"].append(("error", f"Load of {table} {month} failed: {msg}"))
    if finished_any:
        st.cache_data.clear()
        st.rerun()
    st.caption(f"⏳ Waiting for {len(runs)} load run(s)… checking every {POLL_SECONDS} seconds.")



# ---------------------------------------------------------------------------
# Confirmation dialog for a block click
# ---------------------------------------------------------------------------
@st.dialog("Load this month?")
def confirm_load(table_name: str, row: dict):
    month = row["load_month"]
    style = STATUS_STYLE.get(row["status"], {"icon": "", "label": row["status"]})
    st.markdown(f"**{table_name} · {month}**")
    st.markdown(f"{style['icon']} {style['label']}")
    st.markdown(f"Source rows: **{int(row['source_count']):,}** · Target rows: **{int(row['target_count']):,}**")
    if row["status"] == "OK":
        st.info("This month already matches the source. Loading again overwrites it with the same data.")
    if row["status"] == "NO_SOURCE":
        st.warning("The source has no rows for this month, so there is nothing to load.")
    c1, c2 = st.columns(2)
    if c1.button("Start load", type="primary", **BUTTON_WIDTH, disabled=row["status"] == "NO_SOURCE"):
        request_load(table_name, month)
        st.rerun()
    if c2.button("Cancel", **BUTTON_WIDTH):
        st.rerun()



# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------
st.title("🧩 Data Gap Monitor")
st.caption("Monthly load status: target table compared with its source. Click a block to load that month.")

with st.sidebar:
    st.subheader("Controls")
    if st.button("🔄 Refresh data", **BUTTON_WIDTH):
        st.cache_data.clear()
        st.rerun()
    st.markdown("**Legend**")
    for s in STATUS_STYLE.values():
        st.markdown(f"{s['icon']} {s['label']}")
    st.markdown("⏳ Job running")
    st.caption(f"Streamlit {st.__version__} (needs 1.48 or newer)")

for level, text in st.session_state["messages"]:
    getattr(st, level)(text)
st.session_state["messages"] = []

# Poll only while a load started from this session is running
if st.session_state["runs"]:
    poll_runs()

# 1. Table list ---------------------------------------------------------------
st.subheader("1. Monitored tables")
summary = load_table_summary()

if summary.empty:
    st.info(f"No active tables in {SCHEMA}.control. Run the Step 1 setup first.")
    st.stop()

selection = st.dataframe(
    summary,
    hide_index=True,
    **TABLE_WIDTH,
    key="tables",
    on_select="rerun",
    selection_mode="single-row",
    column_config={
        "table_name": "Table",
        "source_table": "Source",
        "target_table": "Target",
        "ok": st.column_config.NumberColumn("🟩 OK"),
        "mismatch": st.column_config.NumberColumn("🟨 Mismatch"),
        "missing": st.column_config.NumberColumn("🟥 Missing"),
        "no_source": st.column_config.NumberColumn("⬜ No source"),
        "last_checked": st.column_config.DatetimeColumn("Last checked", format="YYYY-MM-DD HH:mm"),
    },
)

selected_rows = (selection.get("selection") or {}).get("rows") or []
if not selected_rows:
    st.info("Click a row above to open its month matrix.")
    st.stop()

selected = summary.iloc[selected_rows[0]]
table_name = selected["table_name"]

# 2. Month matrix -------------------------------------------------------------
st.subheader(f"2. Month matrix: {table_name}")
last = selected["last_checked"]
st.caption(
    f"Status last checked: {last:%Y-%m-%d %H:%M} (updated by the reconcile job when data changes)"
    if pd.notna(last) else "Status not checked yet. Run the reconcile job once."
)

status_df = load_month_status(table_name)
if status_df.empty:
    st.warning("No status rows yet for this table. Run the gapfinder_reconcile job once.")
    st.stop()

counts = status_df["status"].value_counts()
c1, c2, c3, c4 = st.columns(4)
c1.metric("🟩 OK", int(counts.get("OK", 0)))
c2.metric("🟨 Mismatch", int(counts.get("MISMATCH", 0)))
c3.metric("🟥 Missing", int(counts.get("MISSING", 0)))
c4.metric("⬜ No source", int(counts.get("NO_SOURCE", 0)))

rows = {r["load_month"]: r for r in status_df.to_dict("records")}
loading = {month for (table, month) in st.session_state["runs"] if table == table_name}
years = sorted({m[:4] for m in rows})

header = st.columns([1] + [1] * 12)
header[0].markdown("**Year**")
for col, name in zip(header[1:], MONTH_NAMES):
    col.markdown(f"**{name}**")

for year in years:
    cols = st.columns([1] + [1] * 12)
    cols[0].markdown(f"**{year}**")
    for col, mm in zip(cols[1:], MONTHS):
        month = f"{year}-{mm}"
        row = rows.get(month)
        if row is None:
            col.write("")
            continue
        if month in loading:
            col.button("⏳", key=f"b_{month}", disabled=True, **BUTTON_WIDTH)
            continue
        icon = STATUS_STYLE.get(row["status"], {"icon": "?"})["icon"]
        tgt = int(row["target_count"])
        text = f"{icon} {tgt / 1000:.1f}k" if tgt else f"{icon} 0"
        if col.button(text, key=f"b_{month}", **BUTTON_WIDTH,
                      help=f"{month}: target {tgt:,} / source {int(row['source_count']):,}"):
            confirm_load(table_name, row)

st.caption("Block text: target rows (k = thousands). Hover a block to see target / source counts.")


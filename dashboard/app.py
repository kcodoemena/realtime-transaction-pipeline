"""
Streamlit monitoring dashboard for the Real-Time Transaction Pipeline.

Displays:
  - Summary metrics (total transactions, fraud rate, avg amount, alert count)
  - Real-time throughput (events/sec over recent windows)
  - Live feed of the most recent flagged transactions (alerts)
  - Alert volume over time (chart)

Connects to the Postgres warehouse to read scored_transactions and alerts.
"""

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
from psycopg2.extras import RealDictCursor
import streamlit as st

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "warehouse")
PG_USER = os.getenv("POSTGRES_USER", "pipeline")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "pipeline_secret")
REFRESH_INTERVAL = int(os.getenv("DASHBOARD_REFRESH_INTERVAL", "10"))

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="Transaction Pipeline Monitor",
    page_icon="📊",
    layout="wide",
)

st.title("Real-Time Transaction Pipeline Monitor")
st.caption("Live view of streaming fraud detection metrics")


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------


@st.cache_resource
def get_connection():
    """Get a database connection (cached per session)."""
    return psycopg2.connect(
        host=PG_HOST,
        port=int(PG_PORT),
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def run_query(query: str, params: tuple = ()) -> pd.DataFrame:
    """Execute a query and return results as a DataFrame."""
    try:
        conn = get_connection()
        return pd.read_sql_query(query, conn, params=params)
    except Exception:
        # Connection may have been lost; clear cache and retry once
        st.cache_resource.clear()
        conn = get_connection()
        return pd.read_sql_query(query, conn, params=params)


# ---------------------------------------------------------------------------
# Summary metrics
# ---------------------------------------------------------------------------


def render_summary_metrics():
    """Display top-level KPI metrics."""
    df = run_query(
        """
        SELECT
            COUNT(*) AS total_transactions,
            COUNT(*) FILTER (WHERE is_alert = TRUE) AS alert_count,
            COUNT(*) FILTER (WHERE fraud_label = TRUE) AS labelled_fraud,
            COALESCE(AVG(amount), 0) AS avg_amount,
            COALESCE(AVG(fraud_score), 0) AS avg_score
        FROM scored_transactions
        """
    )

    if df.empty or df.iloc[0]["total_transactions"] == 0:
        st.info("No transactions in the warehouse yet. Start the pipeline to see data.")
        return

    row = df.iloc[0]
    total = int(row["total_transactions"])
    alerts = int(row["alert_count"])
    labelled = int(row["labelled_fraud"])
    fraud_rate = (labelled / total * 100) if total > 0 else 0

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Transactions", f"{total:,}")
    col2.metric("Alerts Raised", f"{alerts:,}")
    col3.metric("Fraud Rate (labelled)", f"{fraud_rate:.2f}%")
    col4.metric("Avg Amount", f"${float(row['avg_amount']):,.2f}")


# ---------------------------------------------------------------------------
# Throughput chart
# ---------------------------------------------------------------------------


def render_throughput():
    """Show events per minute over the last hour."""
    st.subheader("Throughput (events per minute)")

    df = run_query(
        """
        SELECT
            date_trunc('minute', event_time) AS minute,
            COUNT(*) AS event_count
        FROM scored_transactions
        WHERE event_time >= NOW() - INTERVAL '1 hour'
        GROUP BY minute
        ORDER BY minute
        """
    )

    if df.empty:
        st.info("No recent data. The throughput chart will populate as events flow in.")
        return

    fig = px.area(
        df,
        x="minute",
        y="event_count",
        labels={"minute": "Time", "event_count": "Events / min"},
    )
    fig.update_layout(
        height=300,
        margin=dict(l=20, r=20, t=20, b=20),
        xaxis_title="",
        yaxis_title="Events per minute",
    )
    st.plotly_chart(fig, use_container_width=True)


# ---------------------------------------------------------------------------
# Alert volume over time
# ---------------------------------------------------------------------------


def render_alert_volume():
    """Show alert count per 10-minute bucket."""
    st.subheader("Alert Volume Over Time")

    df = run_query(
        """
        SELECT
            date_trunc('hour', event_time)
              + (EXTRACT(minute FROM event_time)::int / 10) * INTERVAL '10 minutes'
              AS bucket,
            COUNT(*) AS alert_count
        FROM alerts
        WHERE event_time >= NOW() - INTERVAL '6 hours'
        GROUP BY bucket
        ORDER BY bucket
        """
    )

    if df.empty:
        st.info("No alerts recorded in the last 6 hours.")
        return

    fig = px.bar(
        df,
        x="bucket",
        y="alert_count",
        labels={"bucket": "Time (10-min buckets)", "alert_count": "Alerts"},
        color_discrete_sequence=["#e74c3c"],
    )
    fig.update_layout(
        height=300,
        margin=dict(l=20, r=20, t=20, b=20),
        xaxis_title="",
        yaxis_title="Alert count",
    )
    st.plotly_chart(fig, use_container_width=True)


# ---------------------------------------------------------------------------
# Live alert feed
# ---------------------------------------------------------------------------


def render_alert_feed():
    """Show the most recent flagged transactions."""
    st.subheader("Recent Alerts")

    df = run_query(
        """
        SELECT
            a.transaction_id,
            a.account_id,
            a.event_time,
            a.amount,
            a.fraud_score,
            a.fraud_type,
            a.alert_reason,
            s.merchant_name,
            s.location_country
        FROM alerts a
        LEFT JOIN scored_transactions s
            ON a.transaction_id = s.transaction_id
        ORDER BY a.event_time DESC
        LIMIT 25
        """
    )

    if df.empty:
        st.info("No alerts to display.")
        return

    # Format for display
    display_df = df.copy()
    display_df["amount"] = display_df["amount"].apply(lambda x: f"${x:,.2f}")
    display_df["fraud_score"] = display_df["fraud_score"].apply(lambda x: f"{x:.3f}")
    display_df.columns = [
        "Transaction ID",
        "Account",
        "Time",
        "Amount",
        "Score",
        "Fraud Type",
        "Reason",
        "Merchant",
        "Country",
    ]

    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True,
    )


# ---------------------------------------------------------------------------
# Fraud score distribution
# ---------------------------------------------------------------------------


def render_score_distribution():
    """Histogram of fraud scores across all scored transactions."""
    st.subheader("Fraud Score Distribution")

    df = run_query(
        """
        SELECT fraud_score
        FROM scored_transactions
        WHERE event_time >= NOW() - INTERVAL '1 hour'
        """
    )

    if df.empty:
        st.info("No recent scores to display.")
        return

    fig = px.histogram(
        df,
        x="fraud_score",
        nbins=20,
        labels={"fraud_score": "Fraud Score"},
        color_discrete_sequence=["#3498db"],
    )
    fig.update_layout(
        height=280,
        margin=dict(l=20, r=20, t=20, b=20),
        xaxis_title="Fraud Score",
        yaxis_title="Count",
    )
    st.plotly_chart(fig, use_container_width=True)


# ---------------------------------------------------------------------------
# Reconciliation status
# ---------------------------------------------------------------------------


def render_reconciliation():
    """Show the latest reconciliation results."""
    st.subheader("Reconciliation Log (Last 7 Days)")

    df = run_query(
        """
        SELECT
            recon_date,
            stream_alert_count,
            batch_alert_count,
            drift_count,
            drift_pct,
            run_at
        FROM reconciliation_log
        ORDER BY recon_date DESC
        LIMIT 7
        """
    )

    if df.empty:
        st.info(
            "No reconciliation runs yet. "
            "The Airflow daily_reconcile DAG populates this."
        )
        return

    display_df = df.copy()
    display_df["drift_pct"] = display_df["drift_pct"].apply(lambda x: f"{x:.1f}%")
    display_df.columns = [
        "Date",
        "Stream Alerts",
        "Batch Alerts",
        "Drift Count",
        "Drift %",
        "Run At",
    ]

    st.dataframe(display_df, use_container_width=True, hide_index=True)


# ---------------------------------------------------------------------------
# Layout
# ---------------------------------------------------------------------------

render_summary_metrics()

col_left, col_right = st.columns(2)

with col_left:
    render_throughput()
    render_score_distribution()

with col_right:
    render_alert_volume()
    render_reconciliation()

st.divider()
render_alert_feed()


# ---------------------------------------------------------------------------
# Dead Letter Queue metrics
# ---------------------------------------------------------------------------


def render_dlq_metrics():
    """Display Dead Letter Queue summary and recent errors."""
    st.subheader("Dead Letter Queue (DLQ)")

    # Summary counts
    df_summary = run_query(
        """
        SELECT
            COUNT(*) AS total_dlq,
            COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 hour') AS last_hour,
            COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '24 hours') AS last_24h
        FROM dead_letter_events
        """
    )

    if df_summary.empty or df_summary.iloc[0]["total_dlq"] == 0:
        st.info("No dead letter events recorded. The pipeline is processing cleanly.")
        return

    row = df_summary.iloc[0]

    col1, col2, col3 = st.columns(3)
    col1.metric("Total DLQ Events", f"{int(row['total_dlq']):,}")
    col2.metric("Last Hour", f"{int(row['last_hour']):,}")
    col3.metric("Last 24 Hours", f"{int(row['last_24h']):,}")

    # Error type breakdown
    df_types = run_query(
        """
        SELECT
            error_type,
            COUNT(*) AS count,
            MAX(created_at) AS last_seen
        FROM dead_letter_events
        GROUP BY error_type
        ORDER BY count DESC
        """
    )

    if not df_types.empty:
        st.markdown("**Errors by Type**")
        st.dataframe(
            df_types.rename(columns={
                "error_type": "Error Type",
                "count": "Count",
                "last_seen": "Last Seen",
            }),
            use_container_width=True,
            hide_index=True,
        )

    # Recent DLQ entries
    df_recent = run_query(
        """
        SELECT
            dlq_id,
            source_topic,
            error_type,
            error_reason,
            pipeline_component,
            created_at
        FROM dead_letter_events
        ORDER BY created_at DESC
        LIMIT 10
        """
    )

    if not df_recent.empty:
        st.markdown("**Recent DLQ Entries**")
        st.dataframe(
            df_recent.rename(columns={
                "dlq_id": "ID",
                "source_topic": "Source Topic",
                "error_type": "Error Type",
                "error_reason": "Reason",
                "pipeline_component": "Component",
                "created_at": "Time",
            }),
            use_container_width=True,
            hide_index=True,
        )


st.divider()
render_dlq_metrics()

# Auto-refresh note
st.caption(
    f"Dashboard refreshes on page reload. "
    f"Data pulled from Postgres warehouse at {PG_HOST}:{PG_PORT}/{PG_DB}."
)

import streamlit as st
import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import json
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Telecom Churn Analytics",
    page_icon="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg'/>",
    layout="wide",
    initial_sidebar_state="collapsed",
)

MINIO_ENDPOINT = "minio-datalake:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
PARQUET_PATH = "s3://telecom-data/processed/churn_analytics.parquet"
STREAM_PATH = "s3://telecom-data/streaming/live_events.json"

# ---------------------------------------------------------------------------
# Custom CSS
# ---------------------------------------------------------------------------
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
html, body, [class*="css"] { font-family: 'Inter', sans-serif; }
.block-container { padding-top: 1.5rem; padding-bottom: 1rem; }

.kpi-card {
    background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
    border-radius: 12px; padding: 20px 16px; color: white;
    text-align: center; box-shadow: 0 4px 15px rgba(102,126,234,0.3);
}
.kpi-card.coral { background: linear-gradient(135deg, #eb3349 0%, #f45c43 100%); box-shadow: 0 4px 15px rgba(235,51,73,0.3); }
.kpi-card.teal { background: linear-gradient(135deg, #11998e 0%, #38ef7d 100%); box-shadow: 0 4px 15px rgba(17,153,142,0.3); }
.kpi-card.slate { background: linear-gradient(135deg, #2c3e50 0%, #4ca1af 100%); box-shadow: 0 4px 15px rgba(44,62,80,0.3); }
.kpi-card.orange { background: linear-gradient(135deg, #f46b45 0%, #eea849 100%); box-shadow: 0 4px 15px rgba(244,107,69,0.3); }
.kpi-value { font-size: 1.8rem; font-weight: 700; margin: 4px 0; }
.kpi-label { font-size: 0.8rem; font-weight: 500; opacity: 0.9; text-transform: uppercase; letter-spacing: 0.5px; }

.section-header {
    font-size: 1.2rem; font-weight: 600; color: #1a1a2e;
    margin: 1.5rem 0 0.8rem 0; padding-bottom: 6px;
    border-bottom: 3px solid #667eea; display: inline-block;
}

.badge-green { display:inline-block; background:#e8f5e9; color:#2e7d32; padding:4px 12px; border-radius:20px; font-size:0.85rem; font-weight:600; }
.badge-blue { display:inline-block; background:#e3f2fd; color:#1565c0; padding:4px 12px; border-radius:20px; font-size:0.85rem; font-weight:600; }

.live-dot { display:inline-block; width:10px; height:10px; border-radius:50%; background:#4caf50; margin-right:8px; animation: pulse 1.5s infinite; }
@keyframes pulse { 0%,100% { opacity:1; } 50% { opacity:0.3; } }

.footer { text-align:center; color:#999; font-size:0.75rem; padding:2rem 0 1rem 0; border-top:1px solid #f0f0f0; margin-top:3rem; }
[data-testid="stMetric"] { display: none; }
</style>
""", unsafe_allow_html=True)

COLORS = {"Churned": "#eb3349", "Stayed": "#667eea"}
PLOT_LAYOUT = dict(
    font=dict(family="Inter, sans-serif", size=12),
    paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
    margin=dict(l=40, r=20, t=40, b=40),
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
)

EVENT_COLORS = {"payment": "#667eea", "signup": "#38ef7d", "churn": "#eb3349", "support_ticket": "#eea849"}


# ---------------------------------------------------------------------------
# Data loaders
# ---------------------------------------------------------------------------
def _duckdb_con():
    con = duckdb.connect(database=":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_region='us-east-1';")
    con.execute(f"SET s3_access_key_id='{MINIO_ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key='{MINIO_SECRET_KEY}';")
    con.execute(f"SET s3_endpoint='{MINIO_ENDPOINT}';")
    con.execute(f"SET s3_use_ssl=false;")
    con.execute(f"SET s3_url_style='path';")
    return con


@st.cache_data(ttl=300)
def load_batch_data() -> pd.DataFrame:
    con = _duckdb_con()
    df = con.execute(f"SELECT * FROM read_parquet('{PARQUET_PATH}')").fetchdf()
    con.close()
    return df


def load_streaming_data() -> pd.DataFrame:
    """Load live events JSON from MinIO. Returns empty DataFrame on failure."""
    try:
        import s3fs
        fs = s3fs.S3FileSystem(
            key=MINIO_ACCESS_KEY, secret=MINIO_SECRET_KEY,
            client_kwargs={"endpoint_url": f"http://{MINIO_ENDPOINT}", "region_name": "us-east-1"},
        )
        with fs.open(f"telecom-data/streaming/live_events.json", "r") as f:
            events = json.load(f)
        return pd.DataFrame(events)
    except Exception:
        return pd.DataFrame()


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
st.markdown("## Telecom Churn Analytics")
st.caption("Batch ELT (Airflow / DuckDB / MinIO) + Real-time streaming (Kafka)")

tab_batch, tab_live = st.tabs(["Batch Analytics", "Live Stream"])


# ===========================================================================
# TAB 1: BATCH ANALYTICS
# ===========================================================================
with tab_batch:
    try:
        df = load_batch_data()
    except Exception as e:
        st.error(f"**Could not load batch data.** Run the Airflow DAG first.\n\n`{e}`")
        st.stop()

    df["Churn_label"] = df["Churn"].map({1: "Churned", 0: "Stayed"})
    total_customers = len(df)
    churn_rate = df["Churn"].mean() * 100 if total_customers else 0.0
    avg_monthly = df["MonthlyCharges"].mean() if total_customers else 0.0
    avg_total = df["TotalCharges"].mean() if total_customers else 0.0
    churned_count = int(df["Churn"].sum())

    # -- KPI row --
    k1, k2, k3, k4 = st.columns(4)
    with k1:
        st.markdown(f'<div class="kpi-card"><div class="kpi-label">Total Customers</div><div class="kpi-value">{total_customers:,}</div></div>', unsafe_allow_html=True)
    with k2:
        st.markdown(f'<div class="kpi-card coral"><div class="kpi-label">Churn Rate</div><div class="kpi-value">{churn_rate:.1f}%</div><div class="kpi-label">{churned_count:,} lost</div></div>', unsafe_allow_html=True)
    with k3:
        st.markdown(f'<div class="kpi-card teal"><div class="kpi-label">Avg Monthly Charges</div><div class="kpi-value">${avg_monthly:,.2f}</div></div>', unsafe_allow_html=True)
    with k4:
        st.markdown(f'<div class="kpi-card slate"><div class="kpi-label">Avg Total Charges</div><div class="kpi-value">${avg_total:,.0f}</div></div>', unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    # -- Charts row 1 --
    st.markdown('<div class="section-header">Churn Analysis</div>', unsafe_allow_html=True)
    c1, c2 = st.columns(2)

    with c1:
        if "Contract" in df.columns:
            agg = df.groupby(["Contract", "Churn_label"]).size().reset_index(name="Count")
            fig = px.bar(agg, x="Contract", y="Count", color="Churn_label", barmode="group",
                         color_discrete_map=COLORS, labels={"Count": "Customers", "Churn_label": ""})
            fig.update_layout(title="Churn by Contract Type", xaxis_title="", yaxis_title="Customers",
                              yaxis=dict(gridcolor="#f0f0f0"), **PLOT_LAYOUT)
            fig.update_traces(marker_line_width=0, marker_cornerradius=6)
            st.plotly_chart(fig, use_container_width=True)

    with c2:
        fig = px.histogram(df, x="MonthlyCharges", color="Churn_label", nbins=40, barmode="overlay",
                           opacity=0.75, color_discrete_map=COLORS,
                           labels={"MonthlyCharges": "Monthly Charges ($)", "Churn_label": ""})
        fig.update_layout(title="Monthly Charges Distribution", xaxis_title="Monthly Charges ($)",
                          yaxis_title="Count", yaxis=dict(gridcolor="#f0f0f0"), **PLOT_LAYOUT)
        fig.update_traces(marker_line_width=0)
        st.plotly_chart(fig, use_container_width=True)

    # -- Charts row 2 --
    c3, c4 = st.columns(2)
    with c3:
        vc = df["Churn_label"].value_counts()
        fig = go.Figure(go.Pie(labels=vc.index, values=vc.values, hole=0.55,
                               marker=dict(colors=[COLORS.get(l, "#ccc") for l in vc.index]),
                               textinfo="label+percent", textfont_size=13))
        fig.update_layout(title="Overall Churn Split", showlegend=False, **PLOT_LAYOUT)
        st.plotly_chart(fig, use_container_width=True)

    with c4:
        fig = px.box(df, x="Churn_label", y="tenure", color="Churn_label",
                     color_discrete_map=COLORS, labels={"tenure": "Tenure (months)", "Churn_label": ""})
        fig.update_layout(title="Tenure by Churn Status", xaxis_title="", yaxis_title="Tenure (months)",
                          showlegend=False, yaxis=dict(gridcolor="#f0f0f0"), **PLOT_LAYOUT)
        st.plotly_chart(fig, use_container_width=True)

    # -- Multimodal section --
    st.markdown('<div class="section-header">Multimodal View: Billing + Support Tickets</div>', unsafe_allow_html=True)
    st.markdown("Structured billing data joined with unstructured support ticket text on `customerID`.")

    df_tickets = df[df["ticket_text"].notna() & (df["ticket_text"] != "")].copy()
    disp = [c for c in ["customerID", "gender", "Contract", "tenure", "MonthlyCharges", "TotalCharges", "Churn_label", "ticket_text"] if c in df_tickets.columns]

    if not df_tickets.empty:
        st.markdown(f'<span class="badge-green">{len(df_tickets)} customers with support tickets</span>', unsafe_allow_html=True)
        st.dataframe(df_tickets[disp].head(25), use_container_width=True, height=420,
                     column_config={
                         "customerID": st.column_config.TextColumn("Customer ID", width="small"),
                         "ticket_text": st.column_config.TextColumn("Support Ticket", width="large"),
                         "MonthlyCharges": st.column_config.NumberColumn("Monthly ($)", format="$%.2f"),
                         "TotalCharges": st.column_config.NumberColumn("Total ($)", format="$%.0f"),
                         "Churn_label": st.column_config.TextColumn("Status", width="small"),
                         "tenure": st.column_config.NumberColumn("Tenure (mo)", width="small"),
                     })
    else:
        st.info("No customers with linked support tickets found.")

    with st.expander("Explore Full Dataset"):
        st.dataframe(df.head(100), use_container_width=True, height=400)
        st.caption(f"Showing first 100 of {total_customers:,} rows.")


# ===========================================================================
# TAB 2: LIVE STREAM (auto-refreshes every 5 seconds)
# ===========================================================================
with tab_live:
    st.markdown('<span class="live-dot"></span> **Real-time event stream** — Kafka producer simulates OLTP transactions, consumer writes to MinIO every 5s', unsafe_allow_html=True)

    @st.fragment(run_every="5s")
    def live_panel():
        sdf = load_streaming_data()

        if sdf.empty:
            st.warning("No streaming data yet. The Kafka producer and consumer need a few seconds to start.")
            return

        # Parse timestamps
        if "timestamp" in sdf.columns:
            sdf["timestamp"] = pd.to_datetime(sdf["timestamp"], utc=True, errors="coerce")

        total_events = len(sdf)
        now = pd.Timestamp.now(tz="UTC")
        last_60s = sdf[sdf["timestamp"] >= (now - pd.Timedelta(seconds=60))] if "timestamp" in sdf.columns else sdf
        events_per_min = len(last_60s)

        type_counts = sdf["event_type"].value_counts() if "event_type" in sdf.columns else pd.Series(dtype=int)
        payments = int(type_counts.get("payment", 0))
        signups = int(type_counts.get("signup", 0))
        churns = int(type_counts.get("churn", 0))
        tickets = int(type_counts.get("support_ticket", 0))

        # KPI row
        sk1, sk2, sk3, sk4, sk5 = st.columns(5)
        with sk1:
            st.markdown(f'<div class="kpi-card"><div class="kpi-label">Total Events</div><div class="kpi-value">{total_events:,}</div></div>', unsafe_allow_html=True)
        with sk2:
            st.markdown(f'<div class="kpi-card teal"><div class="kpi-label">Events / min</div><div class="kpi-value">{events_per_min}</div></div>', unsafe_allow_html=True)
        with sk3:
            st.markdown(f'<div class="kpi-card"><div class="kpi-label">Payments</div><div class="kpi-value">{payments}</div></div>', unsafe_allow_html=True)
        with sk4:
            st.markdown(f'<div class="kpi-card orange"><div class="kpi-label">Signups</div><div class="kpi-value">{signups}</div></div>', unsafe_allow_html=True)
        with sk5:
            st.markdown(f'<div class="kpi-card coral"><div class="kpi-label">Churns</div><div class="kpi-value">{churns}</div></div>', unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)

        # Charts row
        lc1, lc2 = st.columns(2)

        with lc1:
            if not type_counts.empty:
                fig = go.Figure(go.Bar(
                    x=type_counts.index, y=type_counts.values,
                    marker_color=[EVENT_COLORS.get(t, "#999") for t in type_counts.index],
                    marker_cornerradius=6,
                ))
                fig.update_layout(title="Event Distribution", xaxis_title="", yaxis_title="Count",
                                  yaxis=dict(gridcolor="#f0f0f0"), **PLOT_LAYOUT)
                st.plotly_chart(fig, use_container_width=True)

        with lc2:
            # Events over time (10s buckets)
            if "timestamp" in sdf.columns and len(sdf) > 1:
                time_agg = sdf.set_index("timestamp").resample("10s").size().reset_index(name="count")
                time_agg = time_agg.tail(30)  # last 5 minutes
                fig = px.area(time_agg, x="timestamp", y="count",
                              labels={"timestamp": "", "count": "Events"})
                fig.update_layout(title="Event Throughput (10s windows)", xaxis_title="",
                                  yaxis_title="Events", yaxis=dict(gridcolor="#f0f0f0"), **PLOT_LAYOUT)
                fig.update_traces(fill="tozeroy", line_color="#667eea", fillcolor="rgba(102,126,234,0.15)")
                st.plotly_chart(fig, use_container_width=True)

        # Live event feed table
        st.markdown('<div class="section-header">Latest Transactions</div>', unsafe_allow_html=True)
        feed_cols = [c for c in ["timestamp", "event_type", "customerID", "amount", "method", "contract", "reason", "ticket_text"] if c in sdf.columns]
        recent = sdf[feed_cols].tail(20).iloc[::-1]
        if "timestamp" in recent.columns:
            recent["timestamp"] = recent["timestamp"].dt.strftime("%H:%M:%S")
        st.dataframe(recent, use_container_width=True, height=400,
                     column_config={
                         "timestamp": st.column_config.TextColumn("Time", width="small"),
                         "event_type": st.column_config.TextColumn("Type", width="small"),
                         "customerID": st.column_config.TextColumn("Customer", width="small"),
                         "amount": st.column_config.NumberColumn("Amount", format="$%.2f"),
                     })

    live_panel()


# ---------------------------------------------------------------------------
# Footer
# ---------------------------------------------------------------------------
st.markdown('<div class="footer">Airflow / DuckDB / MinIO / Kafka / Streamlit &nbsp;|&nbsp; Telecom Churn Data Value Chain</div>', unsafe_allow_html=True)

"""Big Data Healthcare Demo Portal.

This Streamlit application is a presentation and operations layer over the
existing Kafka, Spark, Lakehouse, PostgreSQL, Grafana, Airflow and ML stack.
It does not replace or alter pipeline processing logic.
"""

# 1. Imports

from __future__ import annotations

import html
import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import pandas as pd
import plotly.express as px
import streamlit as st
import streamlit.components.v1 as components


# 2. Page config

st.set_page_config(
    page_title="Cá»•ng Demo Big Data Healthcare",
    page_icon=":material/monitoring:",
    layout="wide",
    initial_sidebar_state="expanded",
)


# 3. Constants / paths

APP_NAME = "Cá»•ng Demo Big Data Healthcare"
PROJECT_ROOT = Path(__file__).resolve().parent

RAW_DATASET = "data/raw/hourly_fitbit_sema_df_unprocessed.csv"
BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
GOLD_DIR = "data/gold"
CHECKPOINT_DIR = "data/checkpoints"
MODEL_PATH = "data/models/random_forest/<model_run_id>/spark_model"
METRICS_PATH = "data/models/health_risk_rf_metrics.json"
RUNS_DIR = "data/runs"
LOG_DIR = "data/logs"
EVENT_LOG_PATH = "data/logs/pipeline_events.log"

if Path("/data").exists():
    DATA_DIR = Path("/data")
else:
    DATA_DIR = PROJECT_ROOT / "data"


def data_path(portal_path: str) -> Path:
    """Map a documented data/ path to the current host or container mount."""
    relative = Path(portal_path)
    if relative.parts and relative.parts[0] == "data":
        relative = Path(*relative.parts[1:])
    return DATA_DIR / relative


RAW_PATH = data_path(RAW_DATASET)
BRONZE_PATH = data_path(BRONZE_DIR)
SILVER_PATH = data_path(SILVER_DIR)
GOLD_PATH = data_path(GOLD_DIR)
CHECKPOINT_PATH = data_path(CHECKPOINT_DIR)
MODEL_FILE = data_path(MODEL_PATH)
METRICS_FILE = data_path(METRICS_PATH)
RUNS_PATH = data_path(RUNS_DIR)
LOG_PATH = data_path(LOG_DIR)
EVENT_FILE = data_path(EVENT_LOG_PATH)
MODEL_RUNS_FILE = data_path("data/models/model_runs.jsonl")
LATEST_MODEL_SUMMARY_FILE = data_path("data/models/latest_model_summary.json")
MODEL_COMPARISON_FILE = data_path("data/models/model_comparison.csv")
BENCHMARK_FILE = data_path("data/runs/benchmark_results.csv")
CURRENT_RUN_FILE = data_path("data/runs/current_run_id.txt")

KAFKA_TOPIC = "fitbit_hourly_raw"
POSTGRES_TABLE = "gold_health_data"
RAW_DATASET_CONTAINER = "/data/raw/hourly_fitbit_sema_df_unprocessed.csv"

PRODUCER_LOG_PATH = "/tmp/kafka_producer.log"
SPARK_LOG_PATH = "/tmp/spark_etl.log"
SERVING_LOG_PATH = "/tmp/serving_layer.log"
START_OUTPUT_WAIT_SECONDS = 20
PRODUCER_RECORD_DELAY_SECONDS = 0.05
PRODUCER_HOUR_DELAY_SECONDS = 3.0

GRAFANA_URL = os.getenv("GRAFANA_URL", "http://localhost:3000")
GRAFANA_DASHBOARD_URL = os.getenv("GRAFANA_DASHBOARD_URL", GRAFANA_URL)
SPARK_UI_URL = os.getenv("SPARK_UI_URL", "http://localhost:8080")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://localhost:8081")
MLFLOW_URL = os.getenv("MLFLOW_URL", "http://localhost:5000")

DOCUMENTED_DATASET = {
    "rows": "159,508",
    "users": "71",
    "columns": "39",
    "size": "~21.1 MB",
    "time_range": "2021-04-08 \u2192 2022-01-22",
}

DOCUMENTED_TOP_USERS = pd.DataFrame(
    [
        ("621e301e67b776a240608a72", 5901),
        ("621e367e67b776a24087d75d", 5833),
        ("621e346f67b776a24081744f", 5833),
        ("621e342e67b776a2404ce460", 5329),
        ("621e32d967b776a240627414", 3877),
        ("621e34ca67b776a240be3b69", 3186),
        ("621e34ec67b776a240d60873", 3131),
        ("621e2efa67b776a2409dd1c3", 3104),
        ("621e36dd67b776a240ce9a45", 3023),
        ("621e34db67b776a240c9c2be", 2856),
    ],
    columns=["User ID", "Records"],
)

MEDICAL_WARNING = (
    "Health_Risk_Level lÃ  nhÃ£n rá»§i ro mÃ´ phá»ng dá»±a trÃªn hoáº¡t Ä‘á»™ng, chá»‰ dÃ¹ng "
    "cho demo ká»¹ thuáº­t. ÄÃ¢y khÃ´ng pháº£i cháº©n Ä‘oÃ¡n y khoa vÃ  khÃ´ng Ä‘Æ°á»£c dÃ¹ng "
    "nhÆ° lá»i khuyÃªn y táº¿."
)

MENU_ITEMS = [
    ("Tá»•ng quan há»‡ thá»‘ng", "Kiáº¿n trÃºc vÃ  tráº¡ng thÃ¡i", ":material/monitoring:"),
    ("Äiá»u khiá»ƒn pipeline", "Start, stop, reset", ":material/play_circle:"),
    ("Dá»¯ liá»‡u Medallion", "Bronze, Silver, Gold", ":material/database:"),
    ("Dashboard Grafana", "Trá»±c quan hÃ³a", ":material/dashboard:"),
    ("Traceability", "Run, version, log", ":material/account_tree:"),
    ("Benchmark", "Latency snapshot", ":material/speed:"),
    ("Machine Learning", "Train nhiá»u model", ":material/psychology:"),
    ("So sÃ¡nh mÃ´ hÃ¬nh", "Model comparison", ":material/leaderboard:"),
    ("BÃ¡o cÃ¡o & Káº¿t luáº­n demo", "Ká»‹ch báº£n báº£o vá»‡", ":material/article:"),
]

ARCHITECTURE = {
    "CSV Source": "Fitbit/SEMA raw activity dataset.",
    "Kafka": "Streams JSON records through topic fitbit_hourly_raw.",
    "Spark Streaming": "Processes micro-batches with Structured Streaming.",
    "Bronze/Silver/Gold": "Stores Bronze, Silver and Gold Parquet layers.",
    "PostgreSQL": "Serves Gold data as gold_health_data.",
    "Grafana": "Visualizes activity, BPM and simulated risk.",
    "ML Models": "Compares multiple models trained on Gold data.",
}

MODEL_OPTIONS = {
    "logistic_regression": "Spark Logistic Regression",
    "one_vs_rest_logistic": "Spark One-vs-Rest Logistic Regression",
    "decision_tree": "Spark Decision Tree",
    "random_forest": "Spark Random Forest",
    "multilayer_perceptron": "Spark Multilayer Perceptron",
}


# 4. CSS injection


def inject_custom_css() -> None:
    st.markdown(
        """
        <style>
        :root {
            --bg-main: #F8FAFA;
            --bg-surface: #FFFFFF;
            --bg-muted: #EEF1F1;

            --sidebar-bg: #181A1B;
            --sidebar-card: #222526;

            --text-main: #151718;
            --text-secondary: #4B5560;
            --text-muted: #6B7280;
            --text-inverse: #FFFFFF;

            --accent: #36C7CD;
            --accent-dark: #168A91;
            --accent-soft: #DDF7F8;

            --border: #D9DEDF;
            --border-strong: #B8C0C2;

            --danger: #B42318;
            --danger-soft: #FEE4E2;

            --warning: #B54708;
            --warning-soft: #FEF0C7;

            --success: #027A48;
            --success-soft: #D1FADF;

            --dark-1: var(--text-secondary);
            --dark-2: var(--text-main);
            --light: var(--bg-main);
        }

        .stApp, [data-testid="stAppViewContainer"] {
            background: var(--light);
            color: var(--dark-2);
        }
        [data-testid="stHeader"] {
            background: rgba(250, 252, 252, 0.82);
        }
        .block-container {
            max-width: 1420px;
            padding: 2.25rem 2.25rem 3rem;
        }
        h1, h2, h3, h4, p, label, [data-testid="stMarkdownContainer"] {
            color: var(--dark-2);
        }
        p {
            line-height: 1.55;
        }

        section[data-testid="stSidebar"] {
            background: var(--dark-2);
            border-right: 1px solid rgba(229, 228, 227, 0.12);
        }
        section[data-testid="stSidebar"] > div {
            padding-top: 1.2rem;
        }
        section[data-testid="stSidebar"] * {
            color: var(--light);
        }
        section[data-testid="stSidebar"] hr {
            border-color: rgba(229, 228, 227, 0.13);
            margin: 1.3rem 0;
        }
        .sidebar-brand {
            padding: .25rem .15rem 1.55rem;
        }
        .sidebar-brand .accent-line {
            width: 42px;
            height: 3px;
            border-radius: 5px;
            background: var(--accent);
            margin-bottom: 1.1rem;
        }
        .sidebar-brand h1 {
            color: var(--light);
            font-size: 1.48rem;
            letter-spacing: -.02em;
            line-height: 1.16;
            margin: 0 0 .7rem;
        }
        .sidebar-brand p {
            color: var(--border);
            opacity: .75;
            font-size: .81rem;
            margin: 0 0 .9rem;
        }
        .local-badge {
            display: inline-flex;
            border: 1px solid rgba(76, 209, 214, .38);
            color: var(--accent);
            background: rgba(76, 209, 214, .1);
            border-radius: 999px;
            padding: .28rem .62rem;
            font-weight: 700;
            font-size: .68rem;
            letter-spacing: .13em;
        }
        section[data-testid="stSidebar"] .stButton button {
            min-height: 3.6rem;
            width: 100%;
            text-align: left;
            justify-content: flex-start;
            white-space: pre-line;
            border-radius: .72rem;
            padding: .58rem .75rem;
            font-size: .88rem;
            border: 1px solid transparent;
            background: transparent;
            color: var(--border);
            transition: all .18s ease;
        }
        section[data-testid="stSidebar"] .stButton button:hover {
            border-color: rgba(229, 228, 227, .15);
            background: rgba(229, 228, 227, .05);
            color: var(--light);
        }
        section[data-testid="stSidebar"] .stButton button[kind="primary"],
        section[data-testid="stSidebar"] button[data-testid="stBaseButton-primary"] {
            border: 1px solid rgba(76, 209, 214, .16);
            border-left: 3px solid var(--accent);
            background: rgba(76, 209, 214, .14);
            color: var(--light);
        }
        .side-section-title {
            color: var(--border);
            opacity: .7;
            text-transform: uppercase;
            letter-spacing: .12em;
            font-size: .65rem;
            font-weight: 700;
            margin: .5rem 0 .7rem;
        }
        section[data-testid="stSidebar"] .stLinkButton a {
            background: rgba(229, 228, 227, .03);
            border: 1px solid rgba(229, 228, 227, .13);
            color: var(--border);
            border-radius: .65rem;
            min-height: 2.3rem;
        }
        section[data-testid="stSidebar"] .stLinkButton a:hover {
            border-color: rgba(76, 209, 214, .5);
            color: var(--light);
        }
        .sidebar-footer {
            color: rgba(229, 228, 227, .63);
            font-size: .73rem;
            line-height: 1.6;
            margin-top: 1.35rem;
        }

        .page-header {
            margin-bottom: 1.55rem;
        }
        .eyebrow {
            text-transform: uppercase;
            letter-spacing: .14em;
            color: var(--dark-1);
            opacity: .65;
            font-size: .68rem;
            font-weight: 700;
            margin-bottom: .6rem;
        }
        .page-header h1 {
            letter-spacing: -.045em;
            line-height: 1.07;
            font-size: 2.35rem;
            margin: 0 0 .55rem;
            color: var(--dark-2);
        }
        .page-header p {
            max-width: 820px;
            color: var(--dark-1);
            opacity: .75;
            margin: 0;
            font-size: .97rem;
        }
        .header-row {
            display: flex;
            align-items: center;
            flex-wrap: wrap;
            gap: .7rem;
        }
        .header-badge {
            display: inline-flex;
            align-items: center;
            background: rgba(76, 209, 214, .14);
            color: var(--dark-2);
            border: 1px solid rgba(76, 209, 214, .4);
            border-radius: 999px;
            font-size: .7rem;
            font-weight: 700;
            letter-spacing: .1em;
            padding: .32rem .68rem;
            text-transform: uppercase;
        }
        .panel {
            background: var(--bg-surface);
            border: 1px solid var(--border);
            border-radius: 1rem;
            padding: 1.2rem 1.28rem;
            margin-bottom: .75rem;
        }
        .panel-title {
            color: var(--dark-2);
            font-weight: 700;
            letter-spacing: -.02em;
            font-size: 1.03rem;
            margin-bottom: .25rem;
        }
        .panel-subtitle {
            color: var(--dark-1);
            opacity: .7;
            font-size: .85rem;
            margin-bottom: .85rem;
        }
        .hero-copy {
            background: var(--dark-2);
            border-radius: 1.1rem;
            padding: 2.1rem 2.05rem;
            min-height: 265px;
        }
        .hero-copy .tag {
            color: var(--accent);
            text-transform: uppercase;
            font-size: .68rem;
            letter-spacing: .18em;
            font-weight: 700;
        }
        .hero-copy h2 {
            color: var(--light);
            font-size: 1.72rem;
            letter-spacing: -.035em;
            line-height: 1.22;
            margin: 1rem 0 .9rem;
        }
        .hero-copy p {
            color: var(--border);
            opacity: .86;
            margin: 0;
            max-width: 580px;
        }
        .kpi-card {
            background: var(--bg-surface);
            border: 1px solid var(--border);
            border-radius: .9rem;
            padding: 1rem 1.1rem;
            min-height: 104px;
            margin-bottom: .62rem;
        }
        .kpi-label {
            color: var(--dark-1);
            opacity: .62;
            font-size: .7rem;
            font-weight: 700;
            letter-spacing: .12em;
            text-transform: uppercase;
            margin-bottom: .54rem;
        }
        .kpi-value {
            color: var(--dark-2);
            font-size: 1.52rem;
            letter-spacing: -.035em;
            font-weight: 700;
            line-height: 1.1;
        }
        .kpi-caption {
            color: var(--dark-1);
            opacity: .62;
            font-size: .76rem;
            padding-top: .4rem;
        }
        .section-heading {
            font-size: 1.13rem;
            letter-spacing: -.025em;
            color: var(--dark-2);
            font-weight: 700;
            margin: 1.7rem 0 .75rem;
        }
        .architecture-node {
            border: 1px solid var(--border);
            background: var(--bg-surface);
            border-radius: .86rem;
            padding: .8rem .78rem;
            min-height: 134px;
            position: relative;
        }
        .architecture-node .node-number {
            display: inline-flex;
            color: var(--accent);
            font-size: .67rem;
            font-weight: 700;
            letter-spacing: .1em;
            padding-bottom: .52rem;
        }
        .architecture-node .node-title {
            color: var(--dark-2);
            font-size: .86rem;
            font-weight: 700;
            line-height: 1.25;
            margin-bottom: .43rem;
        }
        .architecture-node .node-copy {
            color: var(--dark-1);
            opacity: .68;
            font-size: .72rem;
            line-height: 1.38;
        }
        .inspection-card {
            margin-top: .45rem;
            border-left: 3px solid var(--accent);
            background: rgba(76, 209, 214, .06);
            border-radius: .65rem;
            padding: .88rem 1rem;
            font-size: .88rem;
        }
        .inspection-card strong {
            display: block;
            margin-bottom: .22rem;
        }
        .notice-card {
            display: flex;
            align-items: flex-start;
            gap: .8rem;
            border: 1px solid rgba(76, 209, 214, .35);
            background: rgba(76, 209, 214, .07);
            border-radius: .85rem;
            padding: .88rem 1rem;
            margin-top: 1.35rem;
        }
        .notice-mark {
            color: var(--accent);
            font-size: 1rem;
            font-weight: 700;
            line-height: 1.45;
        }
        .notice-copy {
            color: var(--dark-2);
            font-size: .85rem;
            line-height: 1.48;
        }
        .status-bar {
            border: 1px solid var(--border);
            border-radius: .85rem;
            padding: .86rem 1rem;
            background: var(--bg-surface);
            margin-bottom: .8rem;
        }
        .status-bar .path {
            color: var(--dark-1);
            opacity: .62;
            font-size: .78rem;
            margin-top: .35rem;
        }
        .status-badge {
            display: inline-flex;
            padding: .25rem .55rem;
            border-radius: 999px;
            font-size: .66rem;
            font-weight: 700;
            letter-spacing: .1em;
            margin-left: .45rem;
        }
        .status-running, .status-ready, .status-available {
            background: rgba(76, 209, 214, .16);
            border: 1px solid rgba(76, 209, 214, .43);
            color: var(--dark-2);
        }
        .status-empty, .status-check, .status-offline, .status-missing {
            background: rgba(229, 228, 227, .36);
            border: 1px solid var(--border);
            color: var(--dark-1);
        }
        .quality-card, .schema-card {
            min-height: 134px;
            border: 1px solid var(--border);
            border-radius: .83rem;
            padding: .95rem 1rem;
            margin-bottom: .75rem;
        }
        .quality-card h4, .schema-card h4 {
            font-size: .88rem;
            margin: 0 0 .5rem;
            color: var(--dark-2);
        }
        .quality-card p, .schema-card p {
            font-size: .78rem;
            margin: 0;
            color: var(--dark-1);
            opacity: .72;
        }
        .service-card {
            border: 1px solid var(--border);
            border-radius: .85rem;
            padding: .9rem .95rem;
            min-height: 126px;
            margin-bottom: .75rem;
        }
        .service-title {
            color: var(--dark-2);
            font-size: .86rem;
            font-weight: 700;
            margin-bottom: .55rem;
        }
        .service-detail {
            color: var(--dark-1);
            opacity: .68;
            font-size: .76rem;
            margin-top: .55rem;
            line-height: 1.38;
        }
        .empty-state {
            text-align: center;
            border: 1px dashed var(--border);
            border-radius: .9rem;
            padding: 2.05rem 1.1rem 1.5rem;
            margin: .35rem 0 .8rem;
        }
        .empty-icon {
            width: 38px;
            height: 38px;
            display: inline-flex;
            align-items: center;
            justify-content: center;
            border-radius: 999px;
            color: var(--accent);
            background: rgba(76, 209, 214, .11);
            font-weight: 700;
            margin-bottom: .72rem;
        }
        .empty-state h3 {
            font-size: .99rem;
            margin: 0 0 .38rem;
        }
        .empty-state p {
            color: var(--dark-1);
            opacity: .67;
            margin: 0 auto .75rem;
            max-width: 520px;
            font-size: .84rem;
        }
        div[data-testid="stButton"] button[kind="primary"],
        button[data-testid="stBaseButton-primary"] {
            background: var(--accent);
            border-color: var(--accent);
            color: var(--dark-2);
            font-weight: 700;
        }
        div[data-testid="stButton"] button[kind="secondary"],
        button[data-testid="stBaseButton-secondary"] {
            border-color: var(--border);
            color: var(--dark-2);
            background: var(--bg-surface);
        }
        div[data-testid="stButton"] button,
        div[data-testid="stLinkButton"] a {
            border-radius: .62rem;
            min-height: 2.7rem;
        }
        [data-testid="stTabs"] [data-baseweb="tab-list"] {
            gap: .45rem;
            border-bottom: 1px solid var(--border);
        }
        [data-testid="stTabs"] [data-baseweb="tab"] {
            padding: .62rem .8rem .72rem;
            color: var(--dark-1);
        }
        [data-testid="stTabs"] [aria-selected="true"] {
            color: var(--dark-2);
            font-weight: 700;
        }
        [data-testid="stTabs"] [data-baseweb="tab-highlight"] {
            background-color: var(--accent);
        }
        [data-testid="stDataFrame"] {
            border: 1px solid var(--border);
            border-radius: .6rem;
            overflow: hidden;
        }

        /* High-contrast UI pass */
        .stApp, [data-testid="stAppViewContainer"], .main, .block-container {
            background: var(--bg-main) !important;
            color: var(--text-main) !important;
        }
        [data-testid="stHeader"] {
            background: rgba(248, 250, 250, 0.92) !important;
        }
        h1, h2, h3, h4, h5, h6 {
            color: var(--text-main) !important;
        }
        p, label, span, [data-testid="stMarkdownContainer"] {
            color: inherit;
        }
        [data-testid="stMarkdownContainer"] p,
        [data-testid="stMarkdownContainer"] li {
            color: var(--text-secondary) !important;
        }

        section[data-testid="stSidebar"] {
            background: var(--sidebar-bg) !important;
            border-right: 1px solid rgba(255, 255, 255, 0.08) !important;
        }
        section[data-testid="stSidebar"] * {
            color: var(--text-inverse) !important;
        }
        .sidebar-brand h1 {
            color: var(--text-inverse) !important;
        }
        .sidebar-brand p,
        .sidebar-footer {
            color: var(--border) !important;
            opacity: 1 !important;
        }
        .local-badge {
            color: var(--accent-soft) !important;
            background: rgba(54, 199, 205, .16) !important;
            border-color: rgba(54, 199, 205, .5) !important;
        }
        section[data-testid="stSidebar"] .stButton button {
            background: transparent !important;
            color: var(--border) !important;
            border: 1px solid transparent !important;
            font-weight: 700 !important;
        }
        section[data-testid="stSidebar"] .stButton button:hover {
            background: rgba(255, 255, 255, .06) !important;
            color: var(--text-inverse) !important;
            border-color: rgba(255, 255, 255, .1) !important;
        }
        section[data-testid="stSidebar"] .stButton button[kind="primary"],
        section[data-testid="stSidebar"] button[data-testid="stBaseButton-primary"] {
            background: rgba(54, 199, 205, .16) !important;
            color: var(--text-inverse) !important;
            border: 1px solid rgba(54, 199, 205, .22) !important;
            border-left: 4px solid var(--accent) !important;
        }
        section[data-testid="stSidebar"] .stLinkButton a {
            background: var(--sidebar-card) !important;
            color: var(--border) !important;
            border: 1px solid rgba(255, 255, 255, .1) !important;
            font-weight: 700 !important;
        }
        section[data-testid="stSidebar"] .stLinkButton a:hover {
            background: rgba(255, 255, 255, .06) !important;
            color: var(--text-inverse) !important;
            border-color: var(--accent) !important;
        }

        .panel, .kpi-card, .architecture-node, .quality-card, .schema-card,
        .service-card, .status-bar, .empty-state {
            background: var(--bg-surface) !important;
            color: var(--text-main) !important;
            border: 1px solid var(--border) !important;
            box-shadow: 0 8px 24px rgba(21, 23, 24, 0.04) !important;
        }
        .hero-copy {
            background: var(--sidebar-bg) !important;
            color: var(--text-inverse) !important;
        }
        .hero-copy h2 {
            color: var(--text-inverse) !important;
        }
        .hero-copy p {
            color: var(--border) !important;
            opacity: 1 !important;
        }
        .hero-copy .tag,
        .architecture-node .node-number {
            color: var(--accent) !important;
        }
        .page-header h1,
        .panel-title,
        .section-heading,
        .service-title,
        .quality-card h4,
        .schema-card h4,
        .architecture-node .node-title,
        .kpi-value,
        .empty-state h3 {
            color: var(--text-main) !important;
        }
        .page-header p,
        .panel-subtitle,
        .service-detail,
        .quality-card p,
        .schema-card p,
        .architecture-node .node-copy,
        .kpi-caption,
        .status-bar .path,
        .empty-state p {
            color: var(--text-secondary) !important;
            opacity: 1 !important;
        }
        .eyebrow, .kpi-label {
            color: var(--text-muted) !important;
            opacity: 1 !important;
        }
        .header-badge, .inspection-card {
            background: var(--accent-soft) !important;
            color: var(--accent-dark) !important;
            border-color: var(--accent) !important;
        }
        .inspection-card strong,
        .notice-copy {
            color: var(--text-main) !important;
        }
        .notice-card {
            background: var(--accent-soft) !important;
            border-color: var(--accent) !important;
        }
        .notice-mark {
            color: var(--accent-dark) !important;
        }

        div[data-testid="stButton"] button,
        button[data-testid="stBaseButton-secondary"],
        div[data-testid="stLinkButton"] a {
            background: var(--bg-surface) !important;
            color: var(--text-main) !important;
            border: 1px solid var(--border-strong) !important;
            border-radius: 12px !important;
            font-weight: 700 !important;
            min-height: 42px !important;
        }
        div[data-testid="stButton"] button:hover,
        button[data-testid="stBaseButton-secondary"]:hover,
        div[data-testid="stLinkButton"] a:hover {
            background: var(--bg-muted) !important;
            color: var(--text-main) !important;
            border-color: var(--accent-dark) !important;
        }
        div[data-testid="stButton"] button[kind="primary"],
        button[data-testid="stBaseButton-primary"] {
            background: var(--accent) !important;
            color: #081112 !important;
            border: 1px solid var(--accent-dark) !important;
            font-weight: 800 !important;
        }
        div[data-testid="stButton"] button[kind="primary"]:hover,
        button[data-testid="stBaseButton-primary"]:hover {
            background: var(--accent-dark) !important;
            color: var(--text-inverse) !important;
        }
        div[data-testid="stButton"] button:disabled {
            background: var(--bg-muted) !important;
            color: var(--text-muted) !important;
            border-color: var(--border) !important;
        }

        [data-testid="stTabs"] [data-baseweb="tab-list"] {
            gap: 8px !important;
            border-bottom: 1px solid var(--border) !important;
        }
        [data-testid="stTabs"] [data-baseweb="tab"] {
            background: var(--bg-surface) !important;
            color: var(--text-secondary) !important;
            border: 1px solid var(--border) !important;
            border-radius: 12px 12px 0 0 !important;
            font-weight: 700 !important;
            padding: .68rem .92rem !important;
        }
        [data-testid="stTabs"] [aria-selected="true"] {
            background: var(--accent-soft) !important;
            color: var(--accent-dark) !important;
            border-color: var(--accent) !important;
        }
        [data-testid="stTabs"] [data-baseweb="tab-highlight"] {
            background-color: var(--accent-dark) !important;
        }

        .status-badge {
            border-radius: 999px !important;
            font-weight: 800 !important;
            letter-spacing: .08em !important;
            border: 1px solid transparent !important;
        }
        .status-running, .status-ready, .status-available, .status-success {
            background: var(--success-soft) !important;
            color: var(--success) !important;
            border-color: rgba(2, 122, 72, .22) !important;
        }
        .status-check, .status-warning {
            background: var(--warning-soft) !important;
            color: var(--warning) !important;
            border-color: rgba(181, 71, 8, .22) !important;
        }
        .status-offline, .status-missing, .status-failed, .status-error {
            background: var(--danger-soft) !important;
            color: var(--danger) !important;
            border-color: rgba(180, 35, 24, .22) !important;
        }
        .status-empty, .status-idle {
            background: var(--bg-muted) !important;
            color: var(--text-secondary) !important;
            border-color: var(--border-strong) !important;
        }

        [data-testid="stDataFrame"] {
            background: var(--bg-surface) !important;
            border: 1px solid var(--border) !important;
            border-radius: 12px !important;
        }
        thead tr th {
            background: var(--bg-muted) !important;
            color: var(--text-main) !important;
            font-weight: 800 !important;
        }
        tbody tr td {
            color: var(--text-main) !important;
        }
        .stSelectbox label,
        .stCheckbox label,
        .stTextInput label {
            color: var(--text-main) !important;
            font-weight: 700 !important;
        }
        [data-baseweb="select"] > div,
        [data-baseweb="input"] {
            background: var(--bg-surface) !important;
            color: var(--text-main) !important;
            border-color: var(--border-strong) !important;
        }
        [data-baseweb="select"] span,
        [data-baseweb="select"] div {
            color: var(--text-main) !important;
        }
        .streamlit-expanderHeader {
            color: var(--text-main) !important;
            background: var(--bg-surface) !important;
            font-weight: 800 !important;
        }
        .stCodeBlock, pre, code {
            background: #111314 !important;
            color: #F8FAFA !important;
            border-radius: 12px !important;
        }
        .stCodeBlock * {
            color: #F8FAFA !important;
        }
        [data-testid="stMetricValue"] {
            color: var(--text-main) !important;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


# 5. Helper UI components


def safe_text(value: Any) -> str:
    return html.escape(str(value))


def navigate_to(page: str) -> None:
    st.session_state.page = page
    st.rerun()


def add_session_log(message: str) -> None:
    timestamp = datetime.now().strftime("%H:%M:%S")
    st.session_state.logs.insert(0, f"{timestamp} | {message}")
    st.session_state.logs = st.session_state.logs[:80]


@dataclass
class CommandResult:
    command: str
    returncode: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def normalize_command_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def run_shell_command(command: str, timeout: int = 60) -> CommandResult:
    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    try:
        completed = subprocess.run(
            command,
            shell=True,
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
            creationflags=creationflags,
        )
        return CommandResult(
            command=command,
            returncode=completed.returncode,
            stdout=(completed.stdout or "").strip(),
            stderr=(completed.stderr or "").strip(),
        )
    except subprocess.TimeoutExpired as exc:
        return CommandResult(
            command=command,
            returncode=124,
            stdout=normalize_command_text(exc.stdout).strip(),
            stderr=f"Command timeout after {timeout}s",
        )
    except Exception as exc:
        return CommandResult(command=command, returncode=1, stdout="", stderr=str(exc))


def format_command_result(label: str, result: CommandResult) -> str:
    lines = [
        f"--- {label} ---",
        f"$ {result.command}",
        f"returncode: {result.returncode}",
    ]
    if result.stdout:
        lines.extend(["[stdout]", result.stdout])
    if result.stderr:
        lines.extend(["[stderr]", result.stderr])
    if not result.stdout and not result.stderr:
        lines.append("(no stdout/stderr)")
    return "\n".join(lines)


def make_step(step: str, status: str, detail: str) -> dict[str, str]:
    return {"Step": step, "Status": status, "Detail": detail}


def command_detail(result: CommandResult, success_detail: str = "Command completed.") -> str:
    if result.ok:
        return success_detail
    detail = result.stderr or result.stdout or "Command failed without output."
    return f"returncode={result.returncode}; {detail[:220]}"


def store_command_result(
    action: str,
    outputs: list[str] | str,
    failed_outputs: list[str] | None = None,
) -> None:
    output_text = "\n\n".join(outputs) if isinstance(outputs, list) else outputs
    failed_outputs = failed_outputs or []
    st.session_state.last_command_output = output_text
    st.session_state.last_error_log = "\n\n".join(failed_outputs)
    st.session_state.last_error_action = action if failed_outputs else ""


def render_copyable_log(text: str, button_label: str = "Copy Error Log") -> None:
    if not text:
        return
    st.code(text, language="text")
    payload = json.dumps(text)
    label = safe_text(button_label)
    components.html(
        f"""
        <div style="font-family: Arial, sans-serif;">
            <button
                id="copy-log-button"
                style="
                    background:#36C7CD;
                    color:#081112;
                    border:1px solid #168A91;
                    border-radius:8px;
                    padding:9px 14px;
                    font-weight:700;
                    cursor:pointer;
                "
            >{label}</button>
            <span id="copy-log-status" style="margin-left:10px;color:#4B5560;font-size:13px;"></span>
        </div>
        <script>
        const payload = {payload};
        const button = document.getElementById("copy-log-button");
        const status = document.getElementById("copy-log-status");
        async function copyPayload() {{
            try {{
                if (navigator.clipboard && window.isSecureContext) {{
                    await navigator.clipboard.writeText(payload);
                }} else {{
                    const area = document.createElement("textarea");
                    area.value = payload;
                    area.style.position = "fixed";
                    area.style.opacity = "0";
                    document.body.appendChild(area);
                    area.focus();
                    area.select();
                    document.execCommand("copy");
                    document.body.removeChild(area);
                }}
                status.textContent = "ÄÃ£ sao chÃ©p";
            }} catch (error) {{
                status.textContent = "KhÃ´ng sao chÃ©p Ä‘Æ°á»£c";
            }}
        }}
        button.addEventListener("click", copyPayload);
        </script>
        """,
        height=52,
    )


def render_sidebar() -> None:
    with st.sidebar:
        st.markdown(
            """
            <div class="sidebar-brand">
                <div class="accent-line"></div>
                <h1>Ná»n táº£ng<br>Dá»¯ liá»‡u Y táº¿</h1>
                <p>Streaming &middot; Lakehouse &middot; ML</p>
                <span class="local-badge">DEMO LOCAL</span>
            </div>
            """,
            unsafe_allow_html=True,
        )

        for page, description, icon in MENU_ITEMS:
            if st.button(
                f"{page}\n{description}",
                icon=icon,
                type="primary" if st.session_state.page == page else "secondary",
                key=f"nav_{page}",
                width="stretch",
            ):
                navigate_to(page)

        st.divider()
        st.markdown('<div class="side-section-title">LiÃªn káº¿t nhanh</div>', unsafe_allow_html=True)
        st.link_button("Grafana", GRAFANA_URL, width="stretch")
        st.link_button("Spark UI", SPARK_UI_URL, width="stretch")
        st.link_button("Airflow", AIRFLOW_URL, width="stretch")
        st.markdown(
            """
            <div class="sidebar-footer">
                Demo Big Data Healthcare<br>
                v1.0 &middot; Docker local
            </div>
            """,
            unsafe_allow_html=True,
        )


def render_page_header(title: str, subtitle: str, badge: str | None = None) -> None:
    badge_html = f'<span class="header-badge">{safe_text(badge)}</span>' if badge else ""
    st.markdown(
        f"""
        <div class="page-header">
            <div class="eyebrow">{APP_NAME}</div>
            <div class="header-row">
                <h1>{safe_text(title)}</h1>
                {badge_html}
            </div>
            <p>{safe_text(subtitle)}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_kpi_card(label: str, value: Any, caption: str | None = None) -> None:
    caption_html = (
        f'<div class="kpi-caption">{safe_text(caption)}</div>' if caption else ""
    )
    st.markdown(
        f"""
        <div class="kpi-card">
            <div class="kpi-label">{safe_text(label)}</div>
            <div class="kpi-value">{safe_text(value)}</div>
            {caption_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_status_badge(status: str) -> str:
    display_labels = {
        "RUNNING": "ÄANG CHáº Y",
        "READY": "Sáº´N SÃ€NG",
        "EMPTY": "TRá»NG",
        "CHECK": "Cáº¦N KIá»‚M TRA",
        "OFFLINE": "ÄANG Táº®T",
        "AVAILABLE": "CÃ“ Sáº´N",
        "MISSING": "THIáº¾U",
        "FAILED": "Lá»–I",
        "ERROR": "Lá»–I",
        "WARNING": "Cáº¢NH BÃO",
        "SUCCESS": "THÃ€NH CÃ”NG",
        "IDLE": "CHá»œ",
    }
    normalized = status.lower().replace(" ", "-")
    if normalized not in {
        "running",
        "ready",
        "empty",
        "check",
        "offline",
        "available",
        "missing",
        "failed",
        "error",
        "warning",
        "success",
        "idle",
    }:
        normalized = "check"
    display_text = display_labels.get(status.upper(), status.upper())
    return (
        f'<span class="status-badge status-{normalized}">'
        f"{safe_text(display_text)}</span>"
    )


def render_empty_state(
    title: str,
    message: str,
    action_label: str | None = None,
    target_page: str | None = None,
    key: str | None = None,
) -> None:
    st.markdown(
        f"""
        <div class="empty-state">
            <div class="empty-icon">i</div>
            <h3>{safe_text(title)}</h3>
            <p>{safe_text(message)}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    if action_label and target_page:
        left, middle, right = st.columns([2, 1.35, 2])
        with middle:
            if st.button(action_label, key=key, width="stretch"):
                navigate_to(target_page)


def render_notice(message: str) -> None:
    st.markdown(
        f"""
        <div class="notice-card">
            <span class="notice-mark">!</span>
            <span class="notice-copy">{safe_text(message)}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_service_card(name: str, status: str, detail: str) -> None:
    st.markdown(
        f"""
        <div class="service-card">
            <div class="service-title">{safe_text(name)}</div>
            {render_status_badge(status)}
            <div class="service-detail">{safe_text(detail)}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def style_chart(figure: Any, height: int = 285) -> Any:
    figure.update_layout(
        height=height,
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        font={"color": "#151718", "family": "Arial, sans-serif", "size": 12},
        margin={"l": 18, "r": 16, "t": 22, "b": 20},
        coloraxis_showscale=False,
    )
    figure.update_xaxes(gridcolor="#D9DEDF", linecolor="#B8C0C2", tickfont={"color": "#4B5560"})
    figure.update_yaxes(gridcolor="#D9DEDF", linecolor="#B8C0C2", tickfont={"color": "#4B5560"})
    return figure


def section_heading(title: str) -> None:
    st.markdown(f'<div class="section-heading">{safe_text(title)}</div>', unsafe_allow_html=True)


# 6. Data loading functions


def parquet_files(directory: Path) -> list[Path]:
    if not directory.exists():
        return []
    return sorted(directory.rglob("*.parquet"), key=lambda path: path.stat().st_mtime)


@st.cache_data(show_spinner=False)
def load_raw_sample() -> pd.DataFrame:
    if not RAW_PATH.exists():
        return pd.DataFrame()
    try:
        return pd.read_csv(RAW_PATH, nrows=2000)
    except Exception:
        return pd.DataFrame()


@st.cache_data(show_spinner=False)
def load_gold_sample() -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    rows_loaded = 0
    for part_file in reversed(parquet_files(GOLD_PATH)):
        try:
            frame = pd.read_parquet(part_file)
        except Exception:
            continue
        frames.append(frame)
        rows_loaded += len(frame)
        if rows_loaded >= 50:
            break
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True).head(50)


@st.cache_data(show_spinner=False)
def load_gold_users() -> list[str]:
    users: set[str] = set()
    for part_file in parquet_files(GOLD_PATH):
        try:
            frame = pd.read_parquet(part_file, columns=["id"])
        except Exception:
            continue
        users.update(frame["id"].dropna().astype(str).tolist())
    return sorted(users)


@st.cache_data(show_spinner=False)
def load_gold_distribution() -> pd.DataFrame:
    counts: dict[str, int] = {}
    for part_file in parquet_files(GOLD_PATH):
        try:
            frame = pd.read_parquet(part_file, columns=["Health_Risk_Level"])
        except Exception:
            continue
        for label, count in frame["Health_Risk_Level"].value_counts().items():
            label_text = str(label)
            counts[label_text] = counts.get(label_text, 0) + int(count)
    return pd.DataFrame(
        [{"Label": label, "Records": count} for label, count in counts.items()]
    )


@st.cache_data(show_spinner=False)
def load_layer_sample(layer_path_text: str, limit: int = 100) -> pd.DataFrame:
    layer_path = data_path(layer_path_text)
    frames: list[pd.DataFrame] = []
    rows_loaded = 0
    for part_file in reversed(parquet_files(layer_path)):
        try:
            frame = pd.read_parquet(part_file)
        except Exception:
            continue
        frames.append(frame)
        rows_loaded += len(frame)
        if rows_loaded >= limit:
            break
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True).head(limit)


@st.cache_data(show_spinner=False)
def layer_overview(layer_path_text: str, row_limit_files: int = 250) -> dict[str, Any]:
    layer_path = data_path(layer_path_text)
    files = parquet_files(layer_path)
    latest = max((file.stat().st_mtime for file in files), default=None)
    columns: list[str] = []
    row_count: int | None = None
    row_note = ""
    if files:
        try:
            row_total = 0
            for file in files[:row_limit_files]:
                frame = pd.read_parquet(file)
                row_total += len(frame)
                if not columns:
                    columns = list(frame.columns)
            row_count = row_total
            if len(files) > row_limit_files:
                row_note = f"ÄÃ£ Ä‘áº¿m {row_limit_files}/{len(files)} file Ä‘á»ƒ trÃ¡nh táº£i quÃ¡ náº·ng."
        except Exception as exc:
            row_note = f"KhÃ´ng Ä‘á»c Ä‘Æ°á»£c row_count: {exc}"
    return {
        "path": str(layer_path),
        "file_count": len(files),
        "total_size_bytes": sum(file.stat().st_size for file in files),
        "row_count": row_count,
        "row_note": row_note,
        "columns": columns,
        "latest_update": datetime.fromtimestamp(latest).strftime("%Y-%m-%d %H:%M:%S") if latest else "",
    }


@st.cache_data(show_spinner=False)
def load_model_metrics() -> dict[str, Any]:
    if not METRICS_FILE.exists():
        return {}
    try:
        return json.loads(METRICS_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


@st.cache_data(show_spinner=False)
def load_model_runs() -> pd.DataFrame:
    if not MODEL_RUNS_FILE.exists():
        return pd.DataFrame()
    rows: list[dict[str, Any]] = []
    try:
        lines = MODEL_RUNS_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return pd.DataFrame()
    for line in lines:
        if not line.strip():
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        rows.append(payload)
    if not rows:
        return pd.DataFrame()
    frame = pd.DataFrame(rows)
    for col in ["accuracy", "macro_precision", "macro_recall", "macro_f1", "weighted_f1"]:
        if col in frame.columns:
            frame[col] = pd.to_numeric(frame[col], errors="coerce")
    if "created_at" in frame.columns:
        frame = frame.sort_values("created_at", ascending=False)
    return frame


@st.cache_data(show_spinner=False)
def load_latest_model_summary() -> dict[str, Any]:
    if not LATEST_MODEL_SUMMARY_FILE.exists():
        return {}
    try:
        return json.loads(LATEST_MODEL_SUMMARY_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


@st.cache_data(show_spinner=False)
def load_model_comparison() -> pd.DataFrame:
    if MODEL_COMPARISON_FILE.exists():
        try:
            return pd.read_csv(MODEL_COMPARISON_FILE)
        except Exception:
            return pd.DataFrame()
    runs = load_model_runs()
    if runs.empty:
        return pd.DataFrame()
    columns = [
        "model_run_id",
        "pipeline_run_id",
        "model_name",
        "model_key",
        "created_at",
        "accuracy",
        "macro_precision",
        "macro_recall",
        "macro_f1",
        "weighted_f1",
        "train_records",
        "test_records",
        "feature_count",
        "model_path",
    ]
    for column in columns:
        if column not in runs.columns:
            runs[column] = ""
    return runs[columns]


@st.cache_data(show_spinner=False)
def load_benchmark_results() -> pd.DataFrame:
    if not BENCHMARK_FILE.exists():
        return pd.DataFrame()
    try:
        frame = pd.read_csv(BENCHMARK_FILE)
    except Exception:
        return pd.DataFrame()
    for col in [
        "total_latency_seconds",
        "kafka_to_bronze_seconds",
        "bronze_to_silver_seconds",
        "silver_to_gold_seconds",
        "gold_to_postgres_seconds",
        "gold_row_count",
        "postgres_row_count",
    ]:
        if col in frame.columns:
            frame[col] = pd.to_numeric(frame[col], errors="coerce")
    return frame


@st.cache_data(show_spinner=False)
def load_current_run_id() -> str:
    if CURRENT_RUN_FILE.exists():
        try:
            return CURRENT_RUN_FILE.read_text(encoding="utf-8").strip()
        except OSError:
            return ""
    runs = load_runs()
    if not runs.empty and "run_id" in runs.columns:
        return str(runs.iloc[0]["run_id"])
    return ""


@st.cache_data(show_spinner=False)
def load_run_detail(run_id: str) -> dict[str, Any]:
    if not run_id:
        return {}
    candidates = [
        RUNS_PATH / run_id / "run_summary.json",
        RUNS_PATH / f"{run_id}.json",
    ]
    for candidate in candidates:
        if not candidate.exists():
            continue
        try:
            return json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}
    return {}


@st.cache_data(show_spinner=False)
def load_data_versions(run_id: str) -> dict[str, Any]:
    if not run_id:
        return {}
    version_file = RUNS_PATH / run_id / "data_versions.json"
    if not version_file.exists():
        return {}
    try:
        return json.loads(version_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


@st.cache_data(show_spinner=False)
def load_runs() -> pd.DataFrame:
    fields = [
        "run_id",
        "status",
        "start_time",
        "end_time",
        "source_file",
        "postgres_table",
        "model_path",
    ]
    if not RUNS_PATH.exists():
        return pd.DataFrame(columns=fields)
    records: list[dict[str, Any]] = []
    for run_file in RUNS_PATH.glob("RUN_*.json"):
        try:
            records.append(json.loads(run_file.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError):
            continue
    if not records:
        return pd.DataFrame(columns=fields)
    frame = pd.DataFrame(records)
    for field in fields:
        if field not in frame.columns:
            frame[field] = ""
    frame = frame.sort_values("start_time", ascending=False).head(10)
    return frame[fields].fillna("")


@st.cache_data(show_spinner=False)
def load_events(limit: int = 50) -> list[str]:
    if not EVENT_FILE.exists():
        return []
    try:
        lines = EVENT_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    return list(reversed(lines[-limit:]))


def layer_snapshot(directory: Path) -> dict[str, Any]:
    files = parquet_files(directory)
    if not files:
        return {"count": 0, "first": None, "latest": None}
    return {
        "count": len(files),
        "first": datetime.fromtimestamp(files[0].stat().st_mtime),
        "latest": datetime.fromtimestamp(files[-1].stat().st_mtime),
    }


def clear_data_caches() -> None:
    load_raw_sample.clear()
    load_gold_sample.clear()
    load_gold_users.clear()
    load_gold_distribution.clear()
    load_layer_sample.clear()
    layer_overview.clear()
    load_model_metrics.clear()
    load_model_runs.clear()
    load_latest_model_summary.clear()
    load_model_comparison.clear()
    load_benchmark_results.clear()
    load_current_run_id.clear()
    load_run_detail.clear()
    load_data_versions.clear()
    load_runs.clear()
    load_events.clear()
    get_pipeline_status.clear()


# 7. Backend command/action functions


def run_command(
    label: str,
    command: list[str],
    timeout: int = 180,
    acceptable_codes: tuple[int, ...] = (0,),
) -> tuple[bool, str]:
    display_command = subprocess.list2cmdline(command)
    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    try:
        result = subprocess.run(
            command,
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
            creationflags=creationflags,
        )
        output = "\n".join(
            item.strip() for item in [result.stdout, result.stderr] if item and item.strip()
        )
        if not output:
            output = f"Command returned exit code {result.returncode}."
        block = f"--- {label} ---\n$ {display_command}\n{output}"
        return result.returncode in acceptable_codes, block
    except FileNotFoundError:
        return False, f"--- {label} ---\n$ {display_command}\nDocker executable was not found."
    except subprocess.TimeoutExpired:
        return False, f"--- {label} ---\n$ {display_command}\nCommand timed out after {timeout} seconds."
    except OSError as exc:
        return False, f"--- {label} ---\n$ {display_command}\nCommand failed: {exc}"


def result_has_docker_runtime_error(result: CommandResult) -> bool:
    combined = f"{result.stdout}\n{result.stderr}".lower()
    return any(
        marker in combined
        for marker in [
            "docker executable was not found",
            "cannot connect to the docker daemon",
            "permission denied while trying to connect",
            "error response from daemon",
            "no such container",
            "is not running",
        ]
    )


def has_docker_runtime_error(output: str) -> bool:
    lowered = output.lower()
    return any(
        marker in lowered
        for marker in [
            "docker executable was not found",
            "cannot connect to the docker daemon",
            "error response from daemon",
            "no such container",
            "is not running",
        ]
    )


def check_container_running(container_name: str) -> tuple[bool, CommandResult]:
    result = run_shell_command(
        f'docker inspect -f "{{{{.State.Running}}}}" {container_name}',
        timeout=15,
    )
    return result.returncode == 0 and result.stdout.strip().lower() == "true", result


def check_process(container_name: str, pattern: str) -> tuple[bool, CommandResult]:
    safe_pattern = f"[{pattern[0]}]{pattern[1:]}" if pattern else pattern
    escaped_pattern = safe_pattern.replace('"', '\\"')
    result = run_shell_command(
        f'docker exec {container_name} bash -lc "pgrep -af \\"{escaped_pattern}\\" || true"',
        timeout=20,
    )
    return result.returncode == 0 and bool(result.stdout.strip()), result


def tail_container_log(container_name: str, log_path: str, lines: int = 120) -> CommandResult:
    return run_shell_command(
        f'docker exec {container_name} bash -lc "if [ -f {log_path} ]; then tail -{lines} {log_path}; else echo \'Log file not found: {log_path}\'; fi"',
        timeout=30,
    )


def count_container_parquet(path: str) -> tuple[int, CommandResult]:
    result = run_shell_command(
        f'docker exec dll-jupyter bash -lc "if [ -d {path} ]; then find {path} -type f -name \'*.parquet\' 2>/dev/null | wc -l; else echo 0; fi"',
        timeout=30,
    )
    try:
        count = int((result.stdout or "0").strip().splitlines()[-1])
    except (ValueError, IndexError):
        count = 0
    return count, result


def resolve_existing_file(
    label: str,
    container_name: str,
    candidates: list[str],
) -> tuple[str | None, list[str], list[str]]:
    outputs: list[str] = []
    failures: list[str] = []
    for candidate in candidates:
        result = run_shell_command(
            f'docker exec {container_name} bash -lc "test -f {candidate}"',
            timeout=15,
        )
        formatted = format_command_result(f"{label}: {candidate}", result)
        outputs.append(formatted)
        if result.ok:
            return candidate, outputs, failures
        failures.append(formatted)
    return None, outputs, failures


def read_runtime_log(log_type: str) -> str:
    configs = {
        "producer": ("Producer Log", "dll-jupyter", PRODUCER_LOG_PATH, 120),
        "spark": ("Spark ETL Log", "dll-spark-master", SPARK_LOG_PATH, 160),
        "serving": ("Serving Layer Log", "dll-jupyter", SERVING_LOG_PATH, 120),
    }
    label, container_name, log_path, lines = configs[log_type]
    result = tail_container_log(container_name, log_path, lines)
    return format_command_result(label, result)


def check_docker_engine() -> tuple[bool, str]:
    return run_command(
        "Docker engine check",
        ["docker", "version", "--format", "Client={{.Client.Version}} Server={{.Server.Version}}"],
        timeout=20,
    )


def check_container_ready(container_name: str) -> tuple[bool, str]:
    ok, output = run_command(
        f"Check container {container_name}",
        ["docker", "inspect", "-f", "{{.State.Running}}", container_name],
        timeout=12,
    )
    if ok and "true" not in output.lower():
        output = f"{output}\nContainer {container_name} is not running."
        ok = False
    return ok, output


def check_container_file(label: str, container_name: str, path: str) -> tuple[bool, str]:
    return run_command(
        label,
        ["docker", "exec", container_name, "test", "-f", path],
        timeout=20,
    )


def run_preflight_checks(
    containers: list[str],
    file_checks: list[tuple[str, str, str]] | None = None,
) -> tuple[bool, list[str], list[str]]:
    outputs: list[str] = []
    failed_outputs: list[str] = []

    ok, output = check_docker_engine()
    outputs.append(output)
    if not ok:
        failed_outputs.append(output)
        return False, outputs, failed_outputs

    all_ok = True
    for container in containers:
        ok, output = check_container_ready(container)
        outputs.append(output)
        if not ok:
            failed_outputs.append(output)
            all_ok = False

    if all_ok:
        for label, container, path in file_checks or []:
            ok, output = check_container_file(label, container, path)
            outputs.append(output)
            if not ok:
                failed_outputs.append(output)
                all_ok = False

    return all_ok, outputs, failed_outputs


def append_event(action: str, status: str, message: str) -> None:
    LOG_PATH.mkdir(parents=True, exist_ok=True)
    one_line = " ".join(str(message).splitlines())
    event = f"{datetime.now():%Y-%m-%d %H:%M:%S} | {action} | {status} | {one_line}\n"
    try:
        with EVENT_FILE.open("a", encoding="utf-8") as log_file:
            log_file.write(event)
    except OSError as exc:
        add_session_log(f"Could not write event log: {exc}")
    load_events.clear()


def write_run_metadata(run_id: str) -> Path:
    RUNS_PATH.mkdir(parents=True, exist_ok=True)
    metadata = {
        "run_id": run_id,
        "start_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "source_file": Path(RAW_DATASET).name,
        "kafka_topic": KAFKA_TOPIC,
        "bronze_path": "/data/bronze",
        "silver_path": "/data/silver",
        "gold_path": "/data/gold",
        "postgres_table": POSTGRES_TABLE,
        "model_path": "/data/models/random_forest/<model_run_id>/spark_model",
        "metrics_path": "/data/models/health_risk_rf_metrics.json",
        "status": "RUNNING",
        "end_time": "",
    }
    run_file = RUNS_PATH / f"{run_id}.json"
    run_file.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    load_runs.clear()
    return run_file


def update_current_run(status: str) -> None:
    run_id = st.session_state.get("current_run_id")
    if not run_id:
        for candidate in sorted(
            RUNS_PATH.glob("RUN_*.json") if RUNS_PATH.exists() else [],
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        ):
            try:
                candidate_data = json.loads(candidate.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if candidate_data.get("status") == "RUNNING":
                run_id = candidate_data.get("run_id", candidate.stem)
                st.session_state.current_run_id = run_id
                break
    if not run_id:
        return
    run_file = RUNS_PATH / f"{run_id}.json"
    if not run_file.exists():
        return
    try:
        metadata = json.loads(run_file.read_text(encoding="utf-8"))
        metadata["status"] = status
        if status != "RUNNING":
            metadata["end_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        run_file.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
        load_runs.clear()
    except (OSError, json.JSONDecodeError):
        add_session_log(f"Could not update metadata for {run_id}.")


def container_running(container_name: str) -> bool:
    ok, output = run_command(
        f"Inspect {container_name}",
        ["docker", "inspect", "-f", "{{.State.Running}}", container_name],
        timeout=12,
    )
    return ok and "true" in output.lower()


@st.cache_data(ttl=8, show_spinner=False)
def get_pipeline_status() -> list[dict[str, str]]:
    kafka_running = container_running("dll-kafka")
    jupyter_running = container_running("dll-jupyter")
    spark_running = container_running("dll-spark-master")
    postgres_running = container_running("dll-postgres")
    grafana_running = container_running("dll-grafana")

    topic_ready = False
    if kafka_running:
        ok, output = run_command(
            "List Kafka topics",
            [
                "docker",
                "exec",
                "dll-kafka",
                "kafka-topics",
                "--list",
                "--bootstrap-server",
                "dll-kafka:9092",
            ],
            timeout=20,
        )
        topic_ready = ok and KAFKA_TOPIC in output

    producer_running = False
    if jupyter_running:
        producer_running, _ = check_process("dll-jupyter", "kafka_producer.py")

    spark_streaming = False
    if spark_running:
        spark_streaming, _ = check_process("dll-spark-master", "SparkSubmit")

    postgres_ready = False
    if postgres_running:
        postgres_ready, _ = run_command(
            "PostgreSQL readiness",
            ["docker", "exec", "dll-postgres", "pg_isready", "-U", "admin", "-d", "healthcaredb"],
            timeout=15,
        )

    bronze = layer_snapshot(BRONZE_PATH)
    silver = layer_snapshot(SILVER_PATH)
    gold = layer_snapshot(GOLD_PATH)

    return [
        {
            "name": "Kafka Broker",
            "status": "RUNNING" if kafka_running else "OFFLINE",
            "detail": "Broker container is available." if kafka_running else "Start the Docker stack to connect.",
        },
        {
            "name": "Kafka Topic",
            "status": "READY" if topic_ready else "CHECK",
            "detail": f"Topic {KAFKA_TOPIC} detected." if topic_ready else f"Topic {KAFKA_TOPIC} not confirmed.",
        },
        {
            "name": "Kafka Producer",
            "status": "RUNNING" if producer_running else "OFFLINE",
            "detail": "kafka_producer.py process detected." if producer_running else "No active kafka_producer.py process detected.",
        },
        {
            "name": "Spark Streaming",
            "status": "RUNNING" if spark_streaming else "OFFLINE",
            "detail": "SparkSubmit process detected." if spark_streaming else "No active SparkSubmit process detected.",
        },
        {
            "name": "Bronze Layer",
            "status": "READY" if bronze["count"] else "EMPTY",
            "detail": f'{bronze["count"]} parquet files detected.',
        },
        {
            "name": "Silver Layer",
            "status": "READY" if silver["count"] else "EMPTY",
            "detail": f'{silver["count"]} parquet files detected.',
        },
        {
            "name": "Gold Layer",
            "status": "READY" if gold["count"] else "EMPTY",
            "detail": f'{gold["count"]} parquet files detected.',
        },
        {
            "name": "PostgreSQL",
            "status": "READY" if postgres_ready else "OFFLINE",
            "detail": "Serving database accepts connections." if postgres_ready else "Database readiness not confirmed.",
        },
        {
            "name": "Grafana",
            "status": "RUNNING" if grafana_running else "OFFLINE",
            "detail": "Dashboard service is available." if grafana_running else "Dashboard container is offline.",
        },
    ]


def start_demo() -> bool:
    run_id = f"RUN_{datetime.now():%Y%m%d_%H%M%S}"
    st.session_state.current_run_id = run_id
    diagnostics: list[dict[str, str]] = []
    outputs: list[str] = []
    failed_outputs: list[str] = []

    def add_command_output(label: str, result: CommandResult) -> None:
        outputs.append(format_command_result(label, result))

    def add_failure(label: str, result: CommandResult) -> None:
        failed_outputs.append(format_command_result(label, result))

    def finish(success: bool, message: str) -> bool:
        st.session_state.start_demo_diagnostics = diagnostics
        store_command_result("START_DEMO", outputs, failed_outputs)
        append_event("START_DEMO", "SUCCESS" if success else "FAILED", message)
        if not success:
            update_current_run("FAILED")
            add_session_log("Start Demo failed. See Start Demo Diagnostics and Error Log.")
        else:
            add_session_log("Start Demo verified pipeline output.")
        clear_data_caches()
        return success

    try:
        write_run_metadata(run_id)
    except OSError as exc:
        error = f"Unable to create run metadata: {exc}"
        store_command_result("START_DEMO", error, [error])
        st.session_state.start_demo_diagnostics = [
            make_step("Run metadata", "FAILED", error),
        ]
        add_session_log("Start Demo failed while creating run metadata.")
        return False

    append_event("START_DEMO", "RUNNING", f"Created {run_id}")
    add_session_log(f"Start Demo initiated: {run_id}.")

    docker_result = run_shell_command(
        'docker version --format "Client={{.Client.Version}} Server={{.Server.Version}}"',
        timeout=20,
    )
    add_command_output("Docker", docker_result)
    if not docker_result.ok:
        diagnostics.append(make_step("Docker", "FAILED", command_detail(docker_result, "Docker is running.")))
        add_failure("Docker", docker_result)
        return finish(False, f"Docker check failed for {run_id}")
    diagnostics.append(make_step("Docker", "OK", docker_result.stdout or "Docker is running."))

    required_containers = ["dll-kafka", "dll-jupyter", "dll-spark-master", "dll-postgres", "dll-grafana"]
    container_failures: list[str] = []
    for container_name in required_containers:
        running, result = check_container_running(container_name)
        add_command_output(f"Container check: {container_name}", result)
        if running:
            diagnostics.append(make_step(f"Container {container_name}", "OK", "Running"))
        else:
            detail = f"Container {container_name} is not running. Please run: docker compose up -d"
            diagnostics.append(make_step(f"Container {container_name}", "FAILED", detail))
            add_failure(f"Container check: {container_name}", result)
            container_failures.append(detail)
    if container_failures:
        return finish(False, f"Container preflight failed for {run_id}")

    raw_result = run_shell_command(
        f"docker exec dll-jupyter test -f {RAW_DATASET_CONTAINER}",
        timeout=15,
    )
    add_command_output("Raw dataset", raw_result)
    if not raw_result.ok:
        detail = (
            "Raw dataset not found inside dll-jupyter at "
            f"{RAW_DATASET_CONTAINER}. Please check docker volume mapping ./data:/data."
        )
        diagnostics.append(make_step("Raw dataset", "FAILED", detail))
        add_failure("Raw dataset", raw_result)
        return finish(False, f"Raw dataset check failed for {run_id}")
    diagnostics.append(make_step("Raw dataset", "OK", RAW_DATASET_CONTAINER))

    baseline_counts: dict[str, int] = {}
    for layer_name, layer_path in [
        ("Bronze", "/data/bronze"),
        ("Silver", "/data/silver"),
        ("Gold", "/data/gold"),
    ]:
        count, result = count_container_parquet(layer_path)
        baseline_counts[layer_name] = count
        add_command_output(f"{layer_name} baseline file count", result)

    producer_path, producer_outputs, producer_path_failures = resolve_existing_file(
        "Resolve Kafka producer script",
        "dll-jupyter",
        [
            "/home/jovyan/work/src/ingestion/kafka_producer.py",
            "work/src/ingestion/kafka_producer.py",
        ],
    )
    outputs.extend(producer_outputs)
    spark_path, spark_outputs, spark_path_failures = resolve_existing_file(
        "Resolve Spark ETL script",
        "dll-spark-master",
        ["/opt/project/src/processing/spark_etl.py"],
    )
    outputs.extend(spark_outputs)
    serving_path, serving_outputs, serving_path_failures = resolve_existing_file(
        "Resolve serving layer script",
        "dll-jupyter",
        [
            "/home/jovyan/work/src/processing/serving_layer.py",
            "work/src/processing/serving_layer.py",
        ],
    )
    outputs.extend(serving_outputs)
    missing_scripts = []
    if producer_path is None:
        missing_scripts.append("Kafka producer script")
        failed_outputs.extend(producer_path_failures)
    if spark_path is None:
        missing_scripts.append("Spark ETL script")
        failed_outputs.extend(spark_path_failures)
    if serving_path is None:
        missing_scripts.append("Serving layer script")
        failed_outputs.extend(serving_path_failures)
    if missing_scripts:
        diagnostics.append(make_step("Source scripts", "FAILED", ", ".join(missing_scripts)))
        return finish(False, f"Source script path check failed for {run_id}")
    diagnostics.append(
        make_step(
            "Source scripts",
            "OK",
            f"Producer={producer_path}; Spark={spark_path}; Serving={serving_path}",
        )
    )

    stale_process_commands = [
        (
            "Stop stale Kafka Producer",
            "docker exec dll-jupyter bash -lc \"pkill -f '[k]afka_producer.py' || true\"",
        ),
        (
            "Stop stale serving layer",
            "docker exec dll-jupyter bash -lc \"pkill -f '[s]erving_layer.py' || true; pkill -f '[p]ortal_serving_loop' || true\"",
        ),
        (
            "Stop stale Spark submit",
            "docker exec -u root dll-spark-master bash -lc \"pkill -f '[S]parkSubmit' || true; pkill -f '[s]park_etl.py' || true; pkill -f '[s]park-submit' || true\"",
        ),
    ]
    stale_warnings: list[str] = []
    for label, command in stale_process_commands:
        result = run_shell_command(command, timeout=30)
        add_command_output(label, result)
        if not result.ok:
            if result_has_docker_runtime_error(result):
                add_failure(label, result)
                diagnostics.append(make_step("Stop stale processes", "FAILED", command_detail(result)))
                return finish(False, f"Could not stop stale demo processes for {run_id}")
            stale_warnings.append(f"{label}: returncode={result.returncode}")
    if stale_warnings:
        diagnostics.append(
            make_step(
                "Stop stale processes",
                "WARNING",
                "Cleanup returned a non-zero code, but no Docker runtime error was detected. Continuing. "
                + " | ".join(stale_warnings),
            )
        )
    else:
        diagnostics.append(make_step("Stop stale processes", "OK", "Old producer, serving and SparkSubmit processes were cleared."))

    clear_logs_commands = [
        ("Clear Jupyter runtime logs", f"docker exec dll-jupyter bash -lc \"rm -f {PRODUCER_LOG_PATH} {SERVING_LOG_PATH}\""),
        ("Clear Spark runtime logs", f"docker exec -u root dll-spark-master bash -lc \"rm -f {SPARK_LOG_PATH}\""),
    ]
    for label, command in clear_logs_commands:
        result = run_shell_command(command, timeout=20)
        add_command_output(label, result)
        if not result.ok:
            diagnostics.append(make_step(label, "FAILED", command_detail(result)))
            add_failure(label, result)
            return finish(False, f"Could not clear runtime logs for {run_id}")

    deps_result = run_shell_command(
        "docker exec -u root dll-jupyter pip install kafka-python psycopg2-binary SQLAlchemy pyarrow",
        timeout=300,
    )
    add_command_output("Jupyter dependencies", deps_result)
    if not deps_result.ok:
        diagnostics.append(make_step("Jupyter dependencies", "FAILED", command_detail(deps_result)))
        add_failure("Jupyter dependencies", deps_result)
        return finish(False, f"Dependency preparation failed for {run_id}")
    diagnostics.append(make_step("Jupyter dependencies", "OK", "kafka-python, psycopg2-binary, SQLAlchemy, pyarrow"))

    spark_ivy_result = run_shell_command(
        "docker exec -u root dll-spark-master bash -lc "
        "\"mkdir -p /tmp/spark-ivy /home/spark/.ivy2/cache /home/spark/.ivy2/jars "
        "/root/.ivy2/cache /root/.ivy2/jars && chmod -R 777 /tmp/spark-ivy /home/spark/.ivy2 /root/.ivy2\"",
        timeout=60,
    )
    add_command_output("Prepare Spark Ivy cache", spark_ivy_result)
    if not spark_ivy_result.ok:
        diagnostics.append(make_step("Spark Ivy cache", "FAILED", command_detail(spark_ivy_result)))
        add_failure("Prepare Spark Ivy cache", spark_ivy_result)
        return finish(False, f"Spark Ivy cache preparation failed for {run_id}")
    diagnostics.append(make_step("Spark Ivy cache", "OK", "Writable Ivy cache prepared for spark-sql-kafka package."))

    topic_reset = run_shell_command(
        "docker exec dll-kafka bash -lc "
        f"\"kafka-topics --delete --if-exists --topic {KAFKA_TOPIC} --bootstrap-server dll-kafka:9092; "
        "for i in 1 2 3 4 5 6 7 8 9 10; do "
        f"kafka-topics --list --bootstrap-server dll-kafka:9092 | grep -qx '{KAFKA_TOPIC}' || exit 0; "
        "sleep 1; done; "
        f"echo 'Topic {KAFKA_TOPIC} was still present after delete wait' >&2; exit 1\"",
        timeout=90,
    )
    add_command_output("Reset Kafka topic backlog", topic_reset)
    if not topic_reset.ok:
        diagnostics.append(make_step("Kafka topic reset", "FAILED", command_detail(topic_reset)))
        add_failure("Reset Kafka topic backlog", topic_reset)
        return finish(False, f"Kafka topic reset failed for {run_id}")
    diagnostics.append(make_step("Kafka topic reset", "OK", "Old Kafka backlog cleared for a clean demo run."))

    checkpoint_reset = run_shell_command(
        "docker exec -u root dll-jupyter bash -lc "
        "\"rm -rf /data/checkpoints/etl && mkdir -p /data/checkpoints\"",
        timeout=30,
    )
    add_command_output("Reset Spark streaming checkpoint", checkpoint_reset)
    if not checkpoint_reset.ok:
        diagnostics.append(make_step("Spark checkpoint reset", "FAILED", command_detail(checkpoint_reset)))
        add_failure("Reset Spark streaming checkpoint", checkpoint_reset)
        return finish(False, f"Spark checkpoint reset failed for {run_id}")
    diagnostics.append(make_step("Spark checkpoint reset", "OK", "Old Kafka offsets cleared for the fresh topic."))

    topic_create = run_shell_command(
        "docker exec dll-kafka kafka-topics --create --if-not-exists "
        f"--topic {KAFKA_TOPIC} --bootstrap-server dll-kafka:9092 --partitions 3 --replication-factor 1",
        timeout=60,
    )
    add_command_output("Create Kafka topic", topic_create)
    if not topic_create.ok:
        diagnostics.append(make_step("Kafka topic", "FAILED", command_detail(topic_create)))
        add_failure("Create Kafka topic", topic_create)
        return finish(False, f"Kafka topic creation failed for {run_id}")

    topic_list = run_shell_command(
        "docker exec dll-kafka kafka-topics --list --bootstrap-server dll-kafka:9092",
        timeout=30,
    )
    add_command_output("Verify Kafka topic", topic_list)
    if topic_list.returncode != 0 or KAFKA_TOPIC not in topic_list.stdout:
        diagnostics.append(make_step("Kafka topic", "FAILED", f"{KAFKA_TOPIC} was not found after creation."))
        add_failure("Verify Kafka topic", topic_list)
        return finish(False, f"Kafka topic verification failed for {run_id}")
    diagnostics.append(make_step("Kafka topic", "OK", f"{KAFKA_TOPIC} exists"))
    diagnostics.append(
        make_step(
            "Producer pacing",
            "OK",
            f"{PRODUCER_HOUR_DELAY_SECONDS}s per simulated hour; "
            f"{PRODUCER_RECORD_DELAY_SECONDS}s between records inside the hour.",
        )
    )

    producer_launch = run_shell_command(
        "docker exec -d dll-jupyter bash -lc "
        f"\"STREAM_DELAY_SECONDS={PRODUCER_RECORD_DELAY_SECONDS} "
        f"SIMULATED_HOUR_DELAY_SECONDS={PRODUCER_HOUR_DELAY_SECONDS} "
        f"nohup python -u {producer_path} > {PRODUCER_LOG_PATH} 2>&1 &\"",
        timeout=30,
    )
    add_command_output("Launch Kafka Producer", producer_launch)
    if not producer_launch.ok:
        diagnostics.append(make_step("Producer", "FAILED", command_detail(producer_launch)))
        add_failure("Launch Kafka Producer", producer_launch)
        return finish(False, f"Producer launch failed for {run_id}")
    time.sleep(3)
    producer_running, producer_process = check_process("dll-jupyter", "kafka_producer.py")
    add_command_output("Verify Kafka Producer process", producer_process)
    if not producer_running:
        producer_log = tail_container_log("dll-jupyter", PRODUCER_LOG_PATH, 80)
        add_command_output("Producer log", producer_log)
        add_failure("Producer log", producer_log)
        diagnostics.append(make_step("Producer", "FAILED", "kafka_producer.py is not running. See Producer log."))
        return finish(False, f"Producer process check failed for {run_id}")
    diagnostics.append(make_step("Producer", "OK", producer_process.stdout.splitlines()[0][:220]))

    spark_launch = run_shell_command(
        "docker exec -d -u root dll-spark-master bash -lc "
        f"\"nohup /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy "
        f"--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 {spark_path} > {SPARK_LOG_PATH} 2>&1 &\"",
        timeout=60,
    )
    add_command_output("Launch Spark ETL", spark_launch)
    if not spark_launch.ok:
        diagnostics.append(make_step("Spark ETL", "FAILED", command_detail(spark_launch)))
        add_failure("Launch Spark ETL", spark_launch)
        return finish(False, f"Spark launch failed for {run_id}")
    time.sleep(10)
    spark_running, spark_process = check_process("dll-spark-master", "SparkSubmit")
    add_command_output("Verify Spark ETL process", spark_process)
    if not spark_running:
        spark_log = tail_container_log("dll-spark-master", SPARK_LOG_PATH, 160)
        add_command_output("Spark ETL log", spark_log)
        add_failure("Spark ETL log", spark_log)
        diagnostics.append(make_step("Spark ETL", "FAILED", "SparkSubmit is not running. See Spark ETL log."))
        return finish(False, f"Spark process check failed for {run_id}")
    diagnostics.append(make_step("Spark ETL", "OK", spark_process.stdout.splitlines()[0][:220]))

    serving_launch = run_shell_command(
        "docker exec -d dll-jupyter bash -lc "
        f"\"nohup bash -lc 'while true; do python {serving_path}; sleep 5; done' > {SERVING_LOG_PATH} 2>&1 &\"",
        timeout=30,
    )
    add_command_output("Launch Serving Layer", serving_launch)
    if not serving_launch.ok:
        diagnostics.append(make_step("Serving layer", "FAILED", command_detail(serving_launch)))
        add_failure("Launch Serving Layer", serving_launch)
        return finish(False, f"Serving launch failed for {run_id}")
    time.sleep(2)
    serving_running, serving_process = check_process("dll-jupyter", "serving_layer.py")
    add_command_output("Verify Serving Layer process", serving_process)
    if not serving_running:
        serving_log = tail_container_log("dll-jupyter", SERVING_LOG_PATH, 120)
        add_command_output("Serving layer log", serving_log)
        add_failure("Serving layer log", serving_log)
        diagnostics.append(make_step("Serving layer", "FAILED", "serving_layer.py loop is not running. See Serving log."))
        return finish(False, f"Serving process check failed for {run_id}")
    diagnostics.append(make_step("Serving layer", "OK", serving_process.stdout.splitlines()[0][:220]))

    diagnostics.append(
        make_step(
            "Output wait",
            "OK",
            f"Waiting {START_OUTPUT_WAIT_SECONDS}s before checking Bronze/Silver/Gold output.",
        )
    )
    time.sleep(START_OUTPUT_WAIT_SECONDS)

    output_generated = False
    for layer_name, layer_path in [
        ("Bronze", "/data/bronze"),
        ("Silver", "/data/silver"),
        ("Gold", "/data/gold"),
    ]:
        after_count, count_result = count_container_parquet(layer_path)
        add_command_output(f"{layer_name} output file count", count_result)
        before_count = baseline_counts.get(layer_name, 0)
        if after_count > before_count:
            output_generated = True
            status = "OK"
        else:
            status = "EMPTY"
        diagnostics.append(
            make_step(
                f"{layer_name} output",
                status,
                f"parquet files before={before_count}, after={after_count}",
            )
        )

    if not output_generated:
        no_output_message = (
            "Pipeline launched but no data output was detected. "
            "Start Demo commands were launched, but no Bronze/Silver/Gold files were generated."
        )
        for label, container_name, log_path, lines in [
            ("Producer log", "dll-jupyter", PRODUCER_LOG_PATH, 120),
            ("Spark ETL log", "dll-spark-master", SPARK_LOG_PATH, 160),
            ("Serving layer log", "dll-jupyter", SERVING_LOG_PATH, 120),
        ]:
            log_result = tail_container_log(container_name, log_path, lines)
            add_command_output(label, log_result)
            failed_outputs.append(format_command_result(label, log_result))
        diagnostics.append(make_step("Pipeline output", "FAILED", no_output_message))
        return finish(False, f"No Bronze/Silver/Gold output detected for {run_id}")

    diagnostics.append(make_step("Pipeline output", "SUCCESS", "At least one Medallion layer generated new parquet files."))
    return finish(True, f"Start Demo verified output for {run_id}")


def stop_demo() -> bool:
    steps = [
        (
            "Stop Serving Layer loop controller",
            ["docker", "exec", "dll-jupyter", "bash", "-lc", "pkill -f '[p]ortal_serving_loop' || true"],
        ),
        (
            "Stop Kafka Producer",
            ["docker", "exec", "dll-jupyter", "bash", "-lc", "pkill -f '[k]afka_producer.py' || true"],
        ),
        (
            "Stop Serving Layer",
            ["docker", "exec", "dll-jupyter", "bash", "-lc", "pkill -f '[s]erving_layer.py' || true"],
        ),
        (
            "Stop Spark Streaming",
            [
                "docker",
                "exec",
                "-u",
                "root",
                "dll-spark-master",
                "bash",
                "-lc",
                "pkill -f '[S]parkSubmit' || true; pkill -f '[s]park_etl.py' || true; pkill -f '[s]park-submit' || true",
            ],
        ),
    ]
    outputs: list[str] = []
    failed_outputs: list[str] = []
    all_ok = True
    for label, command in steps:
        ok, output = run_command(label, command, timeout=30, acceptable_codes=(0, 1))
        if has_docker_runtime_error(output):
            ok = False
        outputs.append(output)
        if not ok:
            failed_outputs.append(output)
        all_ok = all_ok and ok
    store_command_result("STOP_DEMO", outputs, failed_outputs)
    append_event("STOP_DEMO", "SUCCESS" if all_ok else "FAILED", "Streaming processes requested to stop")
    update_current_run("STOPPED" if all_ok else "STOP_FAILED")
    add_session_log("Stop Demo completed." if all_ok else "Stop Demo completed with command errors.")
    get_pipeline_status.clear()
    return all_ok


def reset_local_outputs() -> str:
    data_root = DATA_DIR.resolve()
    deleted: list[str] = []
    for directory in [BRONZE_PATH, SILVER_PATH, GOLD_PATH, CHECKPOINT_PATH]:
        resolved = directory.resolve()
        try:
            resolved.relative_to(data_root)
        except ValueError as exc:
            raise OSError(f"Refusing to clear path outside data directory: {resolved}") from exc
        if directory.exists():
            shutil.rmtree(directory)
        directory.mkdir(parents=True, exist_ok=True)
        deleted.append(str(directory))
    return "Cleared local generated directories:\n" + "\n".join(deleted)


def reset_data() -> bool:
    outputs: list[str] = []
    failed_outputs: list[str] = []
    all_ok = True
    jupyter_is_running = container_running("dll-jupyter")
    kafka_is_running = container_running("dll-kafka")
    spark_is_running = container_running("dll-spark-master")

    stop_steps = []
    if jupyter_is_running:
        stop_steps.append(
            (
                "Stop Kafka Producer and Serving Layer",
                [
                    "docker",
                    "exec",
                    "dll-jupyter",
                    "bash",
                    "-lc",
                    "pkill -f '[k]afka_producer.py' || true; pkill -f '[s]erving_layer.py' || true; pkill -f '[p]ortal_serving_loop' || true",
                ],
                30,
            )
        )
    if spark_is_running:
        stop_steps.append(
            (
                "Stop Spark Streaming",
                [
                    "docker",
                    "exec",
                    "-u",
                    "root",
                    "dll-spark-master",
                    "bash",
                    "-lc",
                    "pkill -f '[S]parkSubmit' || true; pkill -f '[s]park_etl.py' || true; pkill -f '[s]park-submit' || true",
                ],
                30,
            )
        )
    for label, command, timeout in stop_steps:
        ok, output = run_command(label, command, timeout=timeout)
        outputs.append(output)
        if not ok or has_docker_runtime_error(output):
            failed_outputs.append(output)
            all_ok = False

    if jupyter_is_running:
        ok, output = run_command(
            "Clear Bronze/Silver/Gold/checkpoints",
            [
                "docker",
                "exec",
                "-u",
                "root",
                "dll-jupyter",
                "rm",
                "-rf",
                "/data/bronze",
                "/data/silver",
                "/data/gold",
                "/data/checkpoints",
            ],
            timeout=40,
        )
        outputs.append(output)
        if not ok:
            failed_outputs.append(output)
        all_ok = all_ok and ok
    else:
        try:
            outputs.append(f"--- Clear local generated outputs ---\n{reset_local_outputs()}")
        except OSError as exc:
            failure = f"--- Clear local generated outputs ---\nFailed: {exc}"
            outputs.append(failure)
            failed_outputs.append(failure)
            all_ok = False

    maintenance_steps = [
        (
            "Drop PostgreSQL serving tables",
            [
                "docker",
                "exec",
                "dll-postgres",
                "psql",
                "-U",
                "admin",
                "-d",
                "healthcaredb",
                "-c",
                "DROP TABLE IF EXISTS gold_health_data; DROP TABLE IF EXISTS pipeline_runs;",
            ],
            40,
        ),
    ]
    if kafka_is_running:
        maintenance_steps.extend(
            [
                (
                    "Reset Kafka topic backlog",
                    [
                        "docker",
                        "exec",
                        "dll-kafka",
                        "bash",
                        "-lc",
                        (
                            f"kafka-topics --delete --if-exists --topic {KAFKA_TOPIC} "
                            "--bootstrap-server dll-kafka:9092; "
                            "for i in 1 2 3 4 5 6 7 8 9 10; do "
                            f"kafka-topics --list --bootstrap-server dll-kafka:9092 | grep -qx '{KAFKA_TOPIC}' || exit 0; "
                            "sleep 1; done; "
                            f"echo 'Topic {KAFKA_TOPIC} was still present after delete wait' >&2; exit 1"
                        ),
                    ],
                    90,
                ),
                (
                    "Recreate Kafka topic",
                    [
                        "docker",
                        "exec",
                        "dll-kafka",
                        "kafka-topics",
                        "--create",
                        "--if-not-exists",
                        "--topic",
                        KAFKA_TOPIC,
                        "--bootstrap-server",
                        "dll-kafka:9092",
                        "--partitions",
                        "3",
                        "--replication-factor",
                        "1",
                    ],
                    60,
                ),
            ]
        )
    if jupyter_is_running:
        maintenance_steps.extend(
            [
                (
                    "Install Jupyter dependencies",
                    [
                        "docker",
                        "exec",
                        "-u",
                        "root",
                        "dll-jupyter",
                        "pip",
                        "install",
                        "kafka-python",
                        "psycopg2-binary",
                        "SQLAlchemy",
                        "pyarrow",
                    ],
                    300,
                ),
                (
                    "Prepare Spark Ivy cache",
                    [
                        "docker",
                        "exec",
                        "-u",
                        "root",
                        "dll-spark-master",
                        "bash",
                        "-lc",
                        "mkdir -p /tmp/spark-ivy /home/spark/.ivy2/cache /home/spark/.ivy2/jars /root/.ivy2/cache /root/.ivy2/jars && chmod -R 777 /tmp/spark-ivy /home/spark/.ivy2 /root/.ivy2",
                    ],
                    60,
                ),
                (
                    "Warm Spark Kafka package",
                    [
                        "docker",
                        "exec",
                        "-u",
                        "root",
                        "dll-spark-master",
                        "/opt/spark/bin/spark-submit",
                        "--conf",
                        "spark.jars.ivy=/tmp/spark-ivy",
                        "--packages",
                        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
                        "--version",
                    ],
                    300,
                ),
            ]
        )

    for label, command, timeout in maintenance_steps:
        ok, output = run_command(label, command, timeout=timeout)
        outputs.append(output)
        if not ok:
            failed_outputs.append(output)
        all_ok = all_ok and ok

    store_command_result("RESET_DATA", outputs, failed_outputs)
    append_event("RESET_DATA", "SUCCESS" if all_ok else "FAILED", "Generated pipeline outputs cleared")
    update_current_run("RESET" if all_ok else "RESET_FAILED")
    add_session_log("Reset Data completed." if all_ok else "Reset Data completed with command errors.")
    clear_data_caches()
    return all_ok


def train_random_forest() -> bool:
    preflight_ok, preflight_outputs, preflight_failed = run_preflight_checks(
        ["dll-jupyter"],
        [
            (
                "Check Spark MLlib Random Forest training script in src",
                "dll-jupyter",
                "/home/jovyan/work/src/ai_model/train_model.py",
            )
        ],
    )
    if not preflight_ok:
        store_command_result("TRAIN_MODEL", preflight_outputs, preflight_failed)
        append_event("TRAIN_MODEL", "FAILED", "Training preflight failed")
        add_session_log("Train Spark Random Forest preflight failed. See Error Log.")
        return False

    ok, output = run_command(
        "Train Spark Random Forest",
        [
            "docker",
            "exec",
            "-u",
            "root",
            "dll-jupyter",
            "python",
            "/home/jovyan/work/src/ai_model/train_model.py",
        ],
        timeout=600,
    )
    store_command_result("TRAIN_MODEL", output, [] if ok else [output])
    append_event("TRAIN_MODEL", "SUCCESS" if ok else "FAILED", "Spark Random Forest training command executed")
    add_session_log("Train Spark Random Forest completed." if ok else "Train Spark Random Forest failed.")
    load_model_metrics.clear()
    return ok


def sync_gold_to_postgres() -> bool:
    preflight_ok, preflight_outputs, preflight_failed = run_preflight_checks(
        ["dll-jupyter", "dll-postgres"],
        [
            (
                "Check serving layer script",
                "dll-jupyter",
                "/home/jovyan/work/src/processing/serving_layer.py",
            )
        ],
    )
    if not preflight_ok:
        store_command_result("SYNC_POSTGRES", preflight_outputs, preflight_failed)
        append_event("SYNC_POSTGRES", "FAILED", "Serving preflight failed")
        return False
    ok, output = run_command(
        "Sync Gold to PostgreSQL",
        [
            "docker",
            "exec",
            "-u",
            "root",
            "dll-jupyter",
            "python",
            "/home/jovyan/work/src/processing/serving_layer.py",
        ],
        timeout=180,
    )
    store_command_result("SYNC_POSTGRES", output, [] if ok else [output])
    append_event("SYNC_POSTGRES", "SUCCESS" if ok else "FAILED", "Gold data sync requested")
    clear_data_caches()
    return ok


def train_models(model_keys: list[str] | str) -> bool:
    model_arg = ",".join(model_keys) if isinstance(model_keys, list) else model_keys
    if not model_arg:
        model_arg = "random_forest"
    preflight_ok, preflight_outputs, preflight_failed = run_preflight_checks(
        ["dll-jupyter"],
        [
            (
                "Check multi-model training script",
                "dll-jupyter",
                "/home/jovyan/work/src/ai_model/train_model.py",
            )
        ],
    )
    if not preflight_ok:
        store_command_result("TRAIN_MODELS", preflight_outputs, preflight_failed)
        append_event("TRAIN_MODELS", "FAILED", "Training preflight failed")
        return False

    ok, output = run_command(
        f"Train models: {model_arg}",
        [
            "docker",
            "exec",
            "-u",
            "root",
            "dll-jupyter",
            "python",
            "/home/jovyan/work/src/ai_model/train_model.py",
            "--model",
            model_arg,
        ],
        timeout=900,
    )
    outputs = [output]
    failed = [] if ok else [output]

    compare_ok, compare_output = run_command(
        "Generate model comparison",
        [
            "docker",
            "exec",
            "-u",
            "root",
            "dll-jupyter",
            "python",
            "/home/jovyan/work/src/ai_model/compare_models.py",
        ],
        timeout=180,
        acceptable_codes=(0, 1),
    )
    outputs.append(compare_output)
    if not compare_ok:
        failed.append(compare_output)

    all_ok = ok and compare_ok
    store_command_result("TRAIN_MODELS", outputs, failed)
    append_event("TRAIN_MODELS", "SUCCESS" if all_ok else "FAILED", f"Train models requested: {model_arg}")
    clear_data_caches()
    return all_ok


def run_benchmark_snapshot() -> bool:
    preflight_ok, preflight_outputs, preflight_failed = run_preflight_checks(
        ["dll-jupyter"],
        [
            (
                "Check benchmark script",
                "dll-jupyter",
                "/home/jovyan/work/src/benchmark/run_benchmark.py",
            )
        ],
    )
    if not preflight_ok:
        store_command_result("RUN_BENCHMARK", preflight_outputs, preflight_failed)
        append_event("RUN_BENCHMARK", "FAILED", "Benchmark preflight failed")
        return False
    ok, output = run_command(
        "Run benchmark snapshot",
        [
            "docker",
            "exec",
            "-u",
            "root",
            "dll-jupyter",
            "python",
            "/home/jovyan/work/src/benchmark/run_benchmark.py",
            "--scenario-name",
            "web_snapshot",
        ],
        timeout=300,
    )
    store_command_result("RUN_BENCHMARK", output, [] if ok else [output])
    append_event("RUN_BENCHMARK", "SUCCESS" if ok else "FAILED", "Benchmark snapshot requested")
    clear_data_caches()
    return ok


# 8. Page render functions


def render_command_center() -> None:
    render_page_header(
        "Big Data Healthcare Pipeline",
        "Real-time Fitbit/SEMA data platform with Kafka, Spark, Lakehouse, Grafana and ML.",
        "Local Demo",
    )

    left, right = st.columns([1.55, 1], gap="large")
    with left:
        st.markdown(
            """
            <div class="hero-copy">
                <span class="tag">Technical Demo Portal</span>
                <h2>From streaming activity data to analytics and model evidence.</h2>
                <p>
                    A professional demo portal for streaming healthcare activity data,
                    processing it through a Medallion Lakehouse, visualizing it in
                    Grafana and training a demo Spark Random Forest model.
                </p>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with right:
        render_kpi_card("Records", DOCUMENTED_DATASET["rows"], "Fitbit/SEMA source")
        render_kpi_card("Users", DOCUMENTED_DATASET["users"], "Distinct source users")
        render_kpi_card("Time Range", DOCUMENTED_DATASET["time_range"], "Documented dataset span")

    section_heading("Pipeline Architecture")
    architecture_columns = st.columns(len(ARCHITECTURE), gap="small")
    for index, ((title, description), column) in enumerate(
        zip(ARCHITECTURE.items(), architecture_columns), start=1
    ):
        with column:
            st.markdown(
                f"""
                <div class="architecture-node">
                    <div class="node-number">{index:02d}</div>
                    <div class="node-title">{safe_text(title)}</div>
                    <div class="node-copy">{safe_text(description)}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    selected_component = st.selectbox(
        "Choose component to inspect",
        options=list(ARCHITECTURE.keys()),
        key="architecture_component",
    )
    st.markdown(
        f"""
        <div class="inspection-card">
            <strong>{safe_text(selected_component)}</strong>
            {safe_text(ARCHITECTURE[selected_component])}
        </div>
        """,
        unsafe_allow_html=True,
    )

    section_heading("Quick Actions")
    action_1, action_2, action_3, action_4, _ = st.columns([1, 1, 1, 1.15, 2])
    with action_1:
        if st.button("Open Dataset", width="stretch"):
            navigate_to("Dataset")
    with action_2:
        if st.button("Go to Pipeline", type="primary", width="stretch"):
            navigate_to("Pipeline")
    with action_3:
        st.link_button("Open Grafana", GRAFANA_URL, width="stretch")
    with action_4:
        if st.button("View Traceability", width="stretch"):
            navigate_to("Traceability")

    render_notice(MEDICAL_WARNING)


def render_dataset_page() -> None:
    render_page_header(
        "Dataset Workspace",
        "Validate the raw Fitbit/SEMA source, inspect quality notes and preview the Gold layer.",
    )
    raw_exists = RAW_PATH.exists()
    raw_sample = load_raw_sample() if raw_exists else pd.DataFrame()
    status = "AVAILABLE" if raw_exists else "MISSING"

    bar, actions = st.columns([3.4, 1.35], gap="large")
    with bar:
        st.markdown(
            f"""
            <div class="status-bar">
                <strong>Raw File Status</strong>
                {render_status_badge(status)}
                <div class="path">{safe_text(RAW_DATASET)}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with actions:
        button_left, button_right = st.columns(2, gap="small")
        with button_left:
            if st.button("Refresh Dataset", width="stretch"):
                clear_data_caches()
                st.rerun()
        with button_right:
            if st.button("Open Pipeline", type="primary", width="stretch"):
                navigate_to("Pipeline")

    cards = st.columns(5, gap="small")
    for card, (label, value) in zip(
        cards,
        [
            ("Dataset", "Fitbit/SEMA"),
            ("Rows", DOCUMENTED_DATASET["rows"]),
            ("Users", DOCUMENTED_DATASET["users"]),
            ("Columns", DOCUMENTED_DATASET["columns"]),
            ("Size", DOCUMENTED_DATASET["size"]),
        ],
    ):
        with card:
            render_kpi_card(label, value)

    overview, quality, schema, gold_preview = st.tabs(
        ["Overview", "Quality", "Schema Groups", "Gold Preview"]
    )
    with overview:
        metadata_column, chart_column = st.columns([1.03, 1.65], gap="large")
        with metadata_column:
            st.markdown("#### Source Metadata")
            metadata = pd.DataFrame(
                {
                    "Attribute": ["File name", "Type", "Rows", "Users", "Time range", "Path"],
                    "Value": [
                        "hourly_fitbit_sema_df_unprocessed.csv",
                        "Fitbit/SEMA Healthcare",
                        DOCUMENTED_DATASET["rows"],
                        DOCUMENTED_DATASET["users"],
                        DOCUMENTED_DATASET["time_range"],
                        RAW_DATASET,
                    ],
                }
            )
            st.dataframe(metadata, hide_index=True, width="stretch")
            if raw_exists and not raw_sample.empty:
                st.caption(
                    f"Validation read capped at {len(raw_sample):,} rows; "
                    f"{len(raw_sample.columns)} source columns observed."
                )
            elif raw_exists:
                st.caption("The raw file exists, but a validation sample could not be loaded.")
        with chart_column:
            st.markdown("#### Top 10 Users By Records")
            figure = px.bar(
                DOCUMENTED_TOP_USERS.sort_values("Records"),
                x="Records",
                y="User ID",
                orientation="h",
                color_discrete_sequence=["#36C7CD"],
            )
            st.plotly_chart(style_chart(figure, 345), width="stretch")
            st.caption("Documented counts from the raw source; the portal does not load the full CSV.")
        if not raw_exists:
            render_empty_state(
                "Raw dataset is not available.",
                "Place the expected CSV at data/raw/hourly_fitbit_sema_df_unprocessed.csv.",
            )

    with quality:
        quality_items = [
            (
                "Missing-heavy columns",
                "badgeType, scl_avg, step_goal, min_goal, max_goal and some context/mood columns may contain many missing values.",
            ),
            (
                "Technical index columns",
                "H1, _c0 and Unnamed: 0 should be treated as technical noise.",
            ),
            (
                "BMI schema note",
                "BMI may appear as bmi or BMI depending on the source schema.",
            ),
            (
                "Model label warning",
                "Health_Risk_Level is simulated and is not clinical ground truth.",
            ),
        ]
        quality_columns = st.columns(2, gap="medium")
        for index, (title, copy) in enumerate(quality_items):
            with quality_columns[index % 2]:
                st.markdown(
                    f"""
                    <div class="quality-card">
                        <h4>{safe_text(title)}</h4>
                        <p>{safe_text(copy)}</p>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

    with schema:
        schema_groups = [
            ("Movement", "steps, calories, distance, activityType"),
            ("Vitals", "bpm, temperature, bmi/BMI"),
            ("Time", "date, hour"),
            ("Mood", "HAPPY, SAD, ALERT, TIRED, TENSE/ANXIOUS"),
            ("Context", "HOME, GYM, OUTDOORS, WORK/SCHOOL, TRANSIT"),
            ("Gold", "activity_score, Health_Risk_Level"),
        ]
        schema_columns = st.columns(3, gap="medium")
        for index, (name, columns) in enumerate(schema_groups):
            with schema_columns[index % 3]:
                st.markdown(
                    f"""
                    <div class="schema-card">
                        <h4>{safe_text(name)}</h4>
                        <p>{safe_text(columns)}</p>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

    with gold_preview:
        files = parquet_files(GOLD_PATH)
        if not files:
            render_empty_state(
                "Gold data is not available yet.",
                "Start the pipeline to generate Bronze, Silver and Gold layers.",
                "Go to Pipeline",
                "Pipeline",
                "empty_gold_pipeline",
            )
        else:
            sample = load_gold_sample()
            st.markdown(f"**Gold Layer:** `{len(files)}` parquet files detected. Preview is limited to 50 rows.")
            if sample.empty:
                render_empty_state(
                    "Gold preview cannot be loaded.",
                    "Install the required parquet dependency or regenerate the Gold layer.",
                )
            else:
                left_preview, right_preview = st.columns([1.72, 1], gap="large")
                with left_preview:
                    st.dataframe(sample, hide_index=True, width="stretch", height=360)
                with right_preview:
                    distribution = load_gold_distribution()
                    if not distribution.empty:
                        st.markdown("#### Simulated Label Distribution")
                        chart = px.bar(
                            distribution,
                            x="Label",
                            y="Records",
                            color_discrete_sequence=["#36C7CD"],
                        )
                        st.plotly_chart(style_chart(chart, 300), width="stretch")


def render_pipeline_page() -> None:
    render_page_header(
        "Pipeline Control Room",
        "Start, stop, reset and monitor the local streaming pipeline.",
    )

    st.markdown('<div class="panel-title">Control Console</div>', unsafe_allow_html=True)
    st.caption("Operate Kafka ingestion, Spark processing, serving and model training from one console.")
    action_columns = st.columns([1, 1, 1, 1, 2], gap="small")
    start_clicked = action_columns[0].button("Start Demo", type="primary", width="stretch")
    stop_clicked = action_columns[1].button("Stop Demo", width="stretch")
    refresh_clicked = action_columns[2].button("Refresh Status", width="stretch")
    train_clicked = action_columns[3].button("Train Model", width="stretch")

    if start_clicked:
        with st.spinner("Starting the demo pipeline..."):
            start_demo()
        st.rerun()
    if stop_clicked:
        with st.spinner("Stopping streaming processes..."):
            stop_demo()
        st.rerun()
    if refresh_clicked:
        get_pipeline_status.clear()
        add_session_log("Pipeline status refreshed.")
        st.rerun()
    if train_clicked:
        with st.spinner("Training Spark Random Forest model..."):
            train_random_forest()
        st.rerun()

    st.markdown("#### Reset Zone")
    if st.session_state.get("clear_confirm_reset"):
        st.session_state.confirm_reset = False
        st.session_state.clear_confirm_reset = False
    confirmed = st.checkbox(
        "I understand this will delete generated pipeline outputs.",
        key="confirm_reset",
    )
    if st.button("Reset Data", disabled=not confirmed, key="reset_pipeline_data"):
        with st.spinner("Resetting generated data and serving table..."):
            reset_data()
        st.session_state.clear_confirm_reset = True
        st.rerun()

    if st.session_state.start_demo_diagnostics:
        section_heading("Start Demo Diagnostics")
        diagnostics_frame = pd.DataFrame(st.session_state.start_demo_diagnostics)
        st.dataframe(diagnostics_frame, hide_index=True, width="stretch")

    section_heading("Runtime Logs")
    log_cols = st.columns([1, 1, 1, 3], gap="small")
    if log_cols[0].button("View Producer Log", width="stretch"):
        st.session_state.runtime_log_output = read_runtime_log("producer")
        st.session_state.runtime_log_label = "Producer Log"
    if log_cols[1].button("View Spark ETL Log", width="stretch"):
        st.session_state.runtime_log_output = read_runtime_log("spark")
        st.session_state.runtime_log_label = "Spark ETL Log"
    if log_cols[2].button("View Serving Log", width="stretch"):
        st.session_state.runtime_log_output = read_runtime_log("serving")
        st.session_state.runtime_log_label = "Serving Layer Log"
    if st.session_state.runtime_log_output:
        with st.expander(st.session_state.runtime_log_label, expanded=True):
            render_copyable_log(st.session_state.runtime_log_output, f"Copy {st.session_state.runtime_log_label}")

    section_heading("Pipeline Status Board")
    statuses = get_pipeline_status()
    for row_start in range(0, len(statuses), 4):
        status_columns = st.columns(4, gap="medium")
        for column, service in zip(status_columns, statuses[row_start : row_start + 4]):
            with column:
                render_service_card(service["name"], service["status"], service["detail"])

    section_heading("Runtime Console")
    session_logs, command_output, error_log = st.tabs(["Session Logs", "Command Output", "Error Log"])
    with session_logs:
        if st.session_state.logs:
            st.code("\n".join(st.session_state.logs[:80]), language="text")
        else:
            render_empty_state(
                "No pipeline action has been executed in this session.",
                "Use Control Console to start, stop, refresh or train the demo pipeline.",
            )
    with command_output:
        if st.session_state.last_command_output:
            render_copyable_log(st.session_state.last_command_output, "Copy Command Output")
        else:
            render_empty_state(
                "No command output is available.",
                "Output from Start, Stop, Reset or Train actions appears here.",
            )
    with error_log:
        if st.session_state.last_error_log:
            st.warning(f"Latest failed action: {st.session_state.last_error_action}")
            render_copyable_log(st.session_state.last_error_log, "Copy Error Log")
        else:
            render_empty_state(
                "No error log is available.",
                "If a Docker or pipeline command fails, the full error log will appear here.",
            )


def build_grafana_url(user_id: str | None = None) -> str:
    split = urlsplit(GRAFANA_DASHBOARD_URL)
    query = dict(parse_qsl(split.query, keep_blank_values=True))
    if user_id and user_id != "All users":
        query["var-user_id"] = user_id
    return urlunsplit((split.scheme, split.netloc, split.path, urlencode(query), split.fragment))


def metrics_percentage(metrics: dict[str, Any], key: str) -> str:
    value = metrics.get(key)
    if isinstance(value, (float, int)):
        return f"{value * 100:.2f}%"
    return "ChÆ°a cÃ³"


def render_dashboard_ml_page() -> None:
    render_page_header(
        "Analytics & Machine Learning",
        "Explore Grafana dashboards and evaluate the Spark Random Forest model trained from Gold data.",
    )

    dashboard_tab, model_tab = st.tabs(["Grafana Dashboard", "Machine Learning"])
    with dashboard_tab:
        dashboard, controls = st.columns([3, 1], gap="large")
        with controls:
            st.markdown("#### Control Panel")
            users = ["All users"] + load_gold_users()
            selected_user = st.selectbox("User filter", users, key="grafana_user_filter")
            selected_explanation = st.selectbox(
                "Dashboard explanation",
                ["Steps Trend", "Calories Trend", "BPM Trend", "Risk Distribution", "Activity Score"],
                key="dashboard_explanation",
            )
            explanation = {
                "Steps Trend": "Tracks recorded movement volume over time for the selected demo user.",
                "Calories Trend": "Presents energy expenditure values carried through the serving layer.",
                "BPM Trend": "Shows heart-rate sensor readings for operational visualization.",
                "Risk Distribution": "Summarizes the simulated activity-based label distribution.",
                "Activity Score": "Surfaces the engineered Gold-layer activity_score measure.",
            }
            st.markdown(
                f'<div class="inspection-card"><strong>{safe_text(selected_explanation)}</strong>'
                f'{safe_text(explanation[selected_explanation])}</div>',
                unsafe_allow_html=True,
            )
            st.link_button("Open Grafana", build_grafana_url(selected_user), width="stretch")
        with dashboard:
            components.iframe(build_grafana_url(selected_user), height=720, scrolling=True)
            st.caption(
                "If the dashboard is blocked in the frame, open Grafana directly and enable "
                "allow_embedding in Grafana configuration for embedded presentation mode."
            )

    with model_tab:
        metrics = load_model_metrics()
        st.markdown("#### Model Summary")
        summary_columns = st.columns(5, gap="small")
        summary_values = [
            ("Model", "Spark Random Forest"),
            ("Accuracy", metrics_percentage(metrics, "accuracy") if metrics else "Not available"),
            ("Train Records", metrics.get("train_records", "Not available") if metrics else "Not available"),
            ("Test Records", metrics.get("test_records", "Not available") if metrics else "Not available"),
            ("Split", metrics.get("split_strategy", "Not available") if metrics else "Not available"),
        ]
        for column, (label, value) in zip(summary_columns, summary_values):
            with column:
                render_kpi_card(label, value)

        if not metrics:
            render_empty_state(
                "Model metrics are not available.",
                "Run Train Spark Random Forest to generate metrics from Gold data.",
            )

        st.markdown("#### Model Actions")
        ml_action_columns = st.columns([1.2, 1, 1.1, 3], gap="small")
        if ml_action_columns[0].button("Train Spark Random Forest", type="primary", width="stretch"):
            with st.spinner("Training Spark Random Forest model..."):
                train_random_forest()
            st.rerun()
        if ml_action_columns[1].button("Reload Metrics", width="stretch"):
            load_model_metrics.clear()
            add_session_log("Model metrics reloaded.")
            st.rerun()
        show_path = ml_action_columns[2].button("Show Model Path", width="stretch")
        if show_path:
            st.info(f"Model artifact path: {MODEL_PATH}")
        if (
            st.session_state.get("last_error_log")
            and st.session_state.get("last_error_action") == "TRAIN_MODEL"
        ):
            with st.expander("Latest Train Error Log", expanded=True):
                render_copyable_log(st.session_state.last_error_log, "Copy Error Log")

        report_tab, feature_tab, interpretation_tab = st.tabs(
            ["Classification Report", "Feature Importance", "Medical Interpretation"]
        )
        with report_tab:
            report = metrics.get("classification_report", {}) if metrics else {}
            report_rows = []
            for label, values in report.items():
                if isinstance(values, dict):
                    report_rows.append(
                        {
                            "Label": label,
                            "Precision": values.get("precision"),
                            "Recall": values.get("recall"),
                            "F1-score": values.get("f1-score"),
                            "Support": values.get("support"),
                        }
                    )
            if report_rows:
                report_frame = pd.DataFrame(report_rows)
                st.dataframe(
                    report_frame.style.format(
                        {"Precision": "{:.2f}", "Recall": "{:.2f}", "F1-score": "{:.2f}", "Support": "{:.0f}"}
                    ),
                    hide_index=True,
                    width="stretch",
                )
                if "High Risk" in report:
                    st.caption(
                        f"High Risk recall: {report['High Risk'].get('recall', 0):.2f}. "
                        "This evaluates the simulated label only."
                    )
            else:
                render_empty_state(
                    "Classification report is not available.",
                    "Train the model after Gold data is generated.",
                )

        with feature_tab:
            importance = metrics.get("feature_importance", []) if metrics else []
            if importance:
                importance_frame = pd.DataFrame(importance)
                chart = px.bar(
                    importance_frame.sort_values("Importance"),
                    x="Importance",
                    y="Feature",
                    orientation="h",
                    color_discrete_sequence=["#36C7CD"],
                )
                chart_column, table_column = st.columns([1.5, 1], gap="large")
                with chart_column:
                    st.plotly_chart(style_chart(chart, 320), width="stretch")
                with table_column:
                    st.dataframe(
                        importance_frame.style.format({"Importance": "{:.2%}"}),
                        hide_index=True,
                        width="stretch",
                    )
            else:
                render_empty_state(
                    "Feature importance is not available.",
                    "Train the model to produce evaluation artifacts.",
                )

        with interpretation_tab:
            render_notice(MEDICAL_WARNING)
            if metrics:
                st.markdown(
                    """
                    The Spark Random Forest is a technical demonstration trained on Gold data.
                    Its evaluation measures how well it classifies the generated,
                    activity-based label. Feature importance describes model behavior
                    within this demo dataset only.
                    """
                )


def latency_from_start(start_text: str, first_file: datetime | None) -> str:
    if not start_text or first_file is None:
        return "Not available"
    try:
        run_start = datetime.strptime(start_text, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return "Not available"
    seconds = int((first_file - run_start).total_seconds())
    return f"{seconds} s" if seconds >= 0 else "Not available for latest run"


def render_traceability_page() -> None:
    render_page_header(
        "Traceability & Operations",
        "Track lineage, pipeline runs, latency snapshots and operational events.",
    )

    links = st.columns([1, 1, 1, 3], gap="small")
    links[0].link_button("Open Grafana", GRAFANA_URL, width="stretch")
    links[1].link_button("Open Spark UI", SPARK_UI_URL, width="stretch")
    links[2].link_button("Open Airflow", AIRFLOW_URL, width="stretch")

    lineage_tab, runs_tab, latency_tab, events_tab = st.tabs(["Lineage", "Runs", "Latency", "Events"])
    with lineage_tab:
        lineage = pd.DataFrame(
            [
                ("Source file", RAW_DATASET),
                ("Kafka topic", KAFKA_TOPIC),
                ("Bronze path", BRONZE_DIR),
                ("Silver path", SILVER_DIR),
                ("Gold path", GOLD_DIR),
                ("PostgreSQL table", POSTGRES_TABLE),
                ("Model file", MODEL_PATH),
                ("Metrics file", METRICS_PATH),
                ("Run directory", RUNS_DIR),
                ("Event log", EVENT_LOG_PATH),
            ],
            columns=["Stage / Artifact", "Location"],
        )
        st.dataframe(lineage, hide_index=True, width="stretch")

    with runs_tab:
        refresh_column, _ = st.columns([1, 5])
        if refresh_column.button("Refresh Runs", width="stretch"):
            load_runs.clear()
            st.rerun()
        runs = load_runs()
        if runs.empty:
            render_empty_state(
                "No run metadata found.",
                "Start the pipeline to create the first run.",
                "Go to Pipeline",
                "Pipeline",
                "runs_go_pipeline",
            )
        else:
            st.dataframe(runs, hide_index=True, width="stretch")

    with latency_tab:
        runs = load_runs()
        latest_start = "" if runs.empty else str(runs.iloc[0]["start_time"])
        snapshots = [
            ("Bronze", layer_snapshot(BRONZE_PATH)),
            ("Silver", layer_snapshot(SILVER_PATH)),
            ("Gold", layer_snapshot(GOLD_PATH)),
        ]
        if all(snapshot["count"] == 0 for _, snapshot in snapshots):
            render_empty_state(
                "No latency snapshot is available.",
                "Start the pipeline to generate layer files and timing evidence.",
            )
        else:
            latency_rows = []
            for layer, snapshot in snapshots:
                first = snapshot["first"]
                latency_rows.append(
                    {
                        "Layer": layer,
                        "First file": first.strftime("%Y-%m-%d %H:%M:%S") if first else "Not available",
                        "Seconds from latest run start": latency_from_start(latest_start, first),
                        "File count": snapshot["count"],
                    }
                )
            st.dataframe(pd.DataFrame(latency_rows), hide_index=True, width="stretch")

    with events_tab:
        refresh_column, _ = st.columns([1, 5])
        if refresh_column.button("Refresh Events", width="stretch"):
            load_events.clear()
            st.rerun()
        events = load_events(50)
        if not events:
            render_empty_state(
                "No operational events found.",
                "Pipeline actions will appear here after they are executed.",
            )
        else:
            st.code("\n".join(events), language="text")

    with st.expander("Deployment Commands"):
        st.code(
            "\n".join(
                [
                    "docker compose up -d --build",
                    "streamlit run streamlit_app.py",
                    r".\scripts\1_reset_system.ps1",
                    r".\scripts\2_start_demo.ps1",
                    r".\scripts\3_stop_system.ps1",
                ]
            ),
            language="powershell",
        )


def translate_diagnostic_rows(rows: list[dict[str, str]]) -> pd.DataFrame:
    step_labels = {
        "Docker": "Docker",
        "Raw dataset": "Dataset nguá»“n",
        "Source scripts": "Script nguá»“n",
        "Stop stale processes": "Dá»«ng tiáº¿n trÃ¬nh cÅ©",
        "Jupyter dependencies": "ThÆ° viá»‡n Jupyter",
        "Spark Ivy cache": "Cache Spark Ivy",
        "Kafka topic reset": "Reset topic Kafka",
        "Spark checkpoint reset": "Reset checkpoint Spark",
        "Kafka topic": "Topic Kafka",
        "Producer pacing": "Nhá»‹p phÃ¡t dá»¯ liá»‡u",
        "Producer": "Kafka Producer",
        "Spark ETL": "Spark ETL",
        "Serving layer": "Serving Layer",
        "Output wait": "Chá» dá»¯ liá»‡u Ä‘áº§u ra",
        "Bronze output": "Äáº§u ra Bronze",
        "Silver output": "Äáº§u ra Silver",
        "Gold output": "Äáº§u ra Gold",
        "Pipeline output": "Káº¿t quáº£ pipeline",
        "Clear Spark runtime logs": "XÃ³a log Spark",
        "Run metadata": "Metadata láº§n cháº¡y",
    }
    status_labels = {
        "OK": "OK",
        "SUCCESS": "THÃ€NH CÃ”NG",
        "FAILED": "Lá»–I",
        "WARNING": "Cáº¢NH BÃO",
        "EMPTY": "CHÆ¯A TÄ‚NG",
    }
    detail_labels = {
        "Old Kafka backlog cleared for a clean demo run.": "ÄÃ£ xÃ³a backlog Kafka cÅ© Ä‘á»ƒ demo cháº¡y sáº¡ch.",
        "Old Kafka offsets cleared for the fresh topic.": "ÄÃ£ xÃ³a checkpoint offset cÅ© cá»§a Spark.",
        "At least one Medallion layer generated new parquet files.": "Pipeline Ä‘Ã£ sinh thÃªm file parquet á»Ÿ Ã­t nháº¥t má»™t lá»›p Medallion.",
        "Writable Ivy cache prepared for spark-sql-kafka package.": "Cache Ivy Ä‘Ã£ sáºµn sÃ ng cho package Spark Kafka.",
        "Old producer, serving and SparkSubmit processes were cleared.": "ÄÃ£ dá»«ng producer, serving vÃ  SparkSubmit cÅ©.",
    }
    translated = []
    for row in rows:
        step = row.get("Step", "")
        if step.startswith("Container dll-kafka"):
            step = "Container Kafka"
        elif step.startswith("Container dll-jupyter"):
            step = "Container Jupyter"
        elif step.startswith("Container dll-spark-master"):
            step = "Container Spark Master"
        elif step.startswith("Container dll-postgres"):
            step = "Container PostgreSQL"
        elif step.startswith("Container dll-grafana"):
            step = "Container Grafana"
        else:
            step = step_labels.get(step, step)
        translated.append(
            {
                "BÆ°á»›c": step,
                "Tráº¡ng thÃ¡i": status_labels.get(row.get("Status", ""), row.get("Status", "")),
                "Chi tiáº¿t": detail_labels.get(row.get("Detail", ""), row.get("Detail", "")),
            }
        )
    return pd.DataFrame(translated)


def translated_service_card(service: dict[str, str]) -> None:
    name_map = {
        "Kafka Broker": "Kafka Broker",
        "Kafka Topic": "Topic Kafka",
        "Kafka Producer": "Kafka Producer",
        "Spark Streaming": "Spark Streaming",
        "Bronze Layer": "Lá»›p Bronze",
        "Silver Layer": "Lá»›p Silver",
        "Gold Layer": "Lá»›p Gold",
        "PostgreSQL": "PostgreSQL",
        "Grafana": "Grafana",
    }
    detail_map = {
        "Kafka Broker": {
            "RUNNING": "Container Kafka Ä‘ang cháº¡y.",
            "OFFLINE": "Kafka chÆ°a cháº¡y.",
        },
        "Kafka Topic": {
            "READY": f"Topic {KAFKA_TOPIC} Ä‘Ã£ sáºµn sÃ ng.",
            "CHECK": f"ChÆ°a xÃ¡c nháº­n topic {KAFKA_TOPIC}.",
        },
        "Kafka Producer": {
            "RUNNING": "Producer Ä‘ang phÃ¡t dá»¯ liá»‡u tá»« CSV vÃ o Kafka.",
            "OFFLINE": "Producer chÆ°a cháº¡y.",
        },
        "Spark Streaming": {
            "RUNNING": "Spark Structured Streaming Ä‘ang xá»­ lÃ½ dá»¯ liá»‡u.",
            "OFFLINE": "Spark Streaming chÆ°a cháº¡y.",
        },
        "PostgreSQL": {
            "READY": "PostgreSQL sáºµn sÃ ng nháº­n dá»¯ liá»‡u Gold.",
            "OFFLINE": "PostgreSQL chÆ°a cháº¡y.",
        },
        "Grafana": {
            "RUNNING": "Grafana Ä‘ang sáºµn sÃ ng Ä‘á»ƒ trÃ¬nh chiáº¿u dashboard.",
            "OFFLINE": "Grafana chÆ°a cháº¡y.",
        },
    }
    name = service.get("name", "")
    status = service.get("status", "CHECK")
    detail = service.get("detail", "")
    if name in {"Bronze Layer", "Silver Layer", "Gold Layer"}:
        count = detail.split()[0] if detail else "0"
        detail = f"{count} file parquet."
    else:
        detail = detail_map.get(name, {}).get(status, detail)
    render_service_card(name_map.get(name, name), status, detail)


def render_dataset_simple_page() -> None:
    render_page_header(
        "ThÃ´ng tin dá»¯ liá»‡u",
        "Kiá»ƒm tra nhanh dataset Fitbit/SEMA, cháº¥t lÆ°á»£ng dá»¯ liá»‡u vÃ  lá»›p Gold sau xá»­ lÃ½.",
        "Dataset",
    )
    raw_exists = RAW_PATH.exists()
    raw_sample = load_raw_sample() if raw_exists else pd.DataFrame()

    action_left, action_right, spacer = st.columns([1.1, 1.1, 4], gap="small")
    if action_left.button("LÃ m má»›i dá»¯ liá»‡u", width="stretch"):
        clear_data_caches()
        st.rerun()
    if action_right.button("Má»Ÿ Demo", type="primary", width="stretch"):
        navigate_to("Demo")

    kpi_columns = st.columns(4, gap="small")
    with kpi_columns[0]:
        render_kpi_card("File nguá»“n", "CÃ³ sáºµn" if raw_exists else "Thiáº¿u", RAW_DATASET)
    with kpi_columns[1]:
        render_kpi_card("Sá»‘ dÃ²ng", DOCUMENTED_DATASET["rows"], "CSV gá»‘c")
    with kpi_columns[2]:
        render_kpi_card("NgÆ°á»i dÃ¹ng", DOCUMENTED_DATASET["users"], "NgÆ°á»i dÃ¹ng trong nguá»“n")
    with kpi_columns[3]:
        render_kpi_card("Thá»i gian", DOCUMENTED_DATASET["time_range"], "Dá»¯ liá»‡u theo giá»")

    section_heading("TÃ³m táº¯t dataset")
    left, right = st.columns([1.1, 1.6], gap="large")
    with left:
        metadata = pd.DataFrame(
            [
                ("TÃªn file", "hourly_fitbit_sema_df_unprocessed.csv"),
                ("Loáº¡i dá»¯ liá»‡u", "Fitbit/SEMA Healthcare"),
                ("Sá»‘ cá»™t", DOCUMENTED_DATASET["columns"]),
                ("Dung lÆ°á»£ng", DOCUMENTED_DATASET["size"]),
                ("ÄÆ°á»ng dáº«n", RAW_DATASET),
            ],
            columns=["Má»¥c", "GiÃ¡ trá»‹"],
        )
        st.dataframe(metadata, hide_index=True, width="stretch")
        if raw_exists and not raw_sample.empty:
            st.caption(f"Portal chá»‰ Ä‘á»c máº«u {len(raw_sample):,} dÃ²ng Ä‘á»ƒ kiá»ƒm tra nhanh, khÃ´ng load toÃ n bá»™ CSV.")
        elif not raw_exists:
            render_empty_state(
                "ChÆ°a tháº¥y file raw.",
                "HÃ£y kiá»ƒm tra file CSV trong data/raw trÆ°á»›c khi cháº¡y demo.",
            )
    with right:
        chart = px.bar(
            DOCUMENTED_TOP_USERS.sort_values("Records"),
            x="Records",
            y="User ID",
            orientation="h",
            color_discrete_sequence=["#36C7CD"],
        )
        st.plotly_chart(style_chart(chart, 330), width="stretch")

    section_heading("Äiá»ƒm cáº§n nÃ³i khi demo")
    note_columns = st.columns(3, gap="medium")
    notes = [
        ("Nguá»“n CSV", "Dá»¯ liá»‡u hoáº¡t Ä‘á»™ng theo giá» Ä‘Æ°á»£c Ä‘Æ°a vÃ o Kafka Producer."),
        ("LÃ m sáº¡ch dá»¯ liá»‡u", "Má»™t sá»‘ cá»™t thiáº¿u nhiá»u vÃ  cá»™t index ká»¹ thuáº­t Ä‘Æ°á»£c xá»­ lÃ½ á»Ÿ pipeline."),
        ("NhÃ£n mÃ´ phá»ng", "Health_Risk_Level chá»‰ lÃ  nhÃ£n demo ká»¹ thuáº­t, khÃ´ng pháº£i nhÃ£n y khoa tháº­t."),
    ]
    for column, (title, text) in zip(note_columns, notes):
        with column:
            st.markdown(
                f"""
                <div class="quality-card">
                    <h4>{safe_text(title)}</h4>
                    <p>{safe_text(text)}</p>
                </div>
                """,
                unsafe_allow_html=True,
            )

    section_heading("Dá»¯ liá»‡u sau xá»­ lÃ½")
    layer_columns = st.columns(3, gap="small")
    for column, (label, path) in zip(
        layer_columns,
        [("Bronze", BRONZE_PATH), ("Silver", SILVER_PATH), ("Gold", GOLD_PATH)],
    ):
        with column:
            render_kpi_card(f"Lá»›p {label}", len(parquet_files(path)), "file parquet")

    gold_sample = load_gold_sample()
    if gold_sample.empty:
        render_empty_state(
            "ChÆ°a cÃ³ dá»¯ liá»‡u Gold.",
            "Báº¥m Báº¯t Ä‘áº§u demo á»Ÿ tab Demo Ä‘á»ƒ sinh Bronze, Silver vÃ  Gold.",
            "Má»Ÿ Demo",
            "Demo",
            "dataset_to_demo",
        )
    else:
        st.markdown("**Xem trÆ°á»›c Gold:** tá»‘i Ä‘a 50 dÃ²ng.")
        st.dataframe(gold_sample, hide_index=True, width="stretch", height=320)


def render_demo_simple_page() -> None:
    render_page_header(
        "Demo Pipeline",
        "Äiá»u khiá»ƒn luá»“ng CSV â†’ Kafka â†’ Spark â†’ Bronze/Silver/Gold â†’ PostgreSQL.",
        "Demo",
    )

    section_heading("Äiá»u khiá»ƒn demo")
    controls = st.columns([1, 1, 1.2, 3], gap="small")
    if controls[0].button("Báº¯t Ä‘áº§u demo", type="primary", width="stretch"):
        with st.spinner("Äang khá»Ÿi Ä‘á»™ng pipeline demo..."):
            start_demo()
        st.rerun()
    if controls[1].button("Dá»«ng demo", width="stretch"):
        with st.spinner("Äang dá»«ng producer, Spark vÃ  serving..."):
            stop_demo()
        st.rerun()
    if controls[2].button("Cáº­p nháº­t tráº¡ng thÃ¡i", width="stretch"):
        get_pipeline_status.clear()
        st.rerun()

    st.markdown("#### Reset dá»¯ liá»‡u")
    if st.session_state.get("clear_confirm_reset"):
        st.session_state.confirm_reset = False
        st.session_state.clear_confirm_reset = False
    confirmed = st.checkbox(
        "TÃ´i hiá»ƒu thao tÃ¡c nÃ y sáº½ xÃ³a dá»¯ liá»‡u Ä‘Ã£ sinh trong Bronze/Silver/Gold, checkpoint, Kafka topic vÃ  PostgreSQL.",
        key="confirm_reset",
    )
    if st.button("Reset dá»¯ liá»‡u", disabled=not confirmed, key="reset_pipeline_data_simple"):
        with st.spinner("Äang reset dá»¯ liá»‡u demo..."):
            reset_data()
        st.session_state.clear_confirm_reset = True
        st.rerun()

    if st.session_state.start_demo_diagnostics:
        section_heading("Káº¿t quáº£ Start Demo")
        st.dataframe(
            translate_diagnostic_rows(st.session_state.start_demo_diagnostics),
            hide_index=True,
            width="stretch",
        )

    section_heading("Tráº¡ng thÃ¡i pipeline")
    statuses = get_pipeline_status()
    for row_start in range(0, len(statuses), 3):
        columns = st.columns(3, gap="medium")
        for column, service in zip(columns, statuses[row_start : row_start + 3]):
            with column:
                translated_service_card(service)

    section_heading("Log cáº§n xem khi demo")
    log_cols = st.columns([1, 1, 1, 3], gap="small")
    if log_cols[0].button("Log Producer", width="stretch"):
        st.session_state.runtime_log_output = read_runtime_log("producer")
        st.session_state.runtime_log_label = "Log Producer"
    if log_cols[1].button("Log Spark", width="stretch"):
        st.session_state.runtime_log_output = read_runtime_log("spark")
        st.session_state.runtime_log_label = "Log Spark"
    if log_cols[2].button("Log Serving", width="stretch"):
        st.session_state.runtime_log_output = read_runtime_log("serving")
        st.session_state.runtime_log_label = "Log Serving"

    if st.session_state.runtime_log_output:
        with st.expander(st.session_state.runtime_log_label, expanded=True):
            render_copyable_log(st.session_state.runtime_log_output, "Sao chÃ©p log")

    if st.session_state.last_error_log:
        with st.expander("Log lá»—i gáº§n nháº¥t", expanded=True):
            render_copyable_log(st.session_state.last_error_log, "Sao chÃ©p log lá»—i")
    elif st.session_state.last_command_output:
        with st.expander("Output lá»‡nh gáº§n nháº¥t"):
            render_copyable_log(st.session_state.last_command_output, "Sao chÃ©p output")


def render_dashboard_ml_simple_page() -> None:
    render_page_header(
        "Dashboard + ML",
        "TrÃ¬nh chiáº¿u Grafana vÃ  train/evaluate mÃ´ hÃ¬nh Spark Random Forest tá»« dá»¯ liá»‡u Gold.",
        "Analytics",
    )

    dashboard_tab, model_tab = st.tabs(["Dashboard Grafana", "Spark Random Forest"])
    with dashboard_tab:
        dashboard, controls = st.columns([3, 1], gap="large")
        with controls:
            st.markdown("#### Bá»™ Ä‘iá»u khiá»ƒn")
            users = ["Táº¥t cáº£ ngÆ°á»i dÃ¹ng"] + load_gold_users()
            selected_user = st.selectbox("Lá»c ngÆ°á»i dÃ¹ng", users, key="grafana_user_filter_vi")
            grafana_user = "All users" if selected_user == "Táº¥t cáº£ ngÆ°á»i dÃ¹ng" else selected_user
            selected_note = st.selectbox(
                "GÃ³c nhÃ¬n cáº§n trÃ¬nh bÃ y",
                ["Xu hÆ°á»›ng bÆ°á»›c chÃ¢n", "Calories", "Nhá»‹p tim BPM", "PhÃ¢n bá»‘ nhÃ£n mÃ´ phá»ng", "Activity score"],
                key="dashboard_note_vi",
            )
            notes = {
                "Xu hÆ°á»›ng bÆ°á»›c chÃ¢n": "Theo dÃµi sá»‘ bÆ°á»›c theo thá»i gian cá»§a ngÆ°á»i dÃ¹ng demo.",
                "Calories": "Quan sÃ¡t nÄƒng lÆ°á»£ng tiÃªu thá»¥ sau khi dá»¯ liá»‡u Ä‘Æ°á»£c Ä‘Æ°a vÃ o serving layer.",
                "Nhá»‹p tim BPM": "Hiá»ƒn thá»‹ chá»‰ sá»‘ BPM Ä‘á»ƒ minh há»a dashboard váº­n hÃ nh.",
                "PhÃ¢n bá»‘ nhÃ£n mÃ´ phá»ng": "TÃ³m táº¯t Health_Risk_Level Ä‘Æ°á»£c sinh cho má»¥c Ä‘Ã­ch demo.",
                "Activity score": "Chá»‰ sá»‘ Ä‘Æ°á»£c táº¡o á»Ÿ Gold layer tá»« bÆ°á»›c chÃ¢n vÃ  calories.",
            }
            st.markdown(
                f'<div class="inspection-card"><strong>{safe_text(selected_note)}</strong>'
                f'{safe_text(notes[selected_note])}</div>',
                unsafe_allow_html=True,
            )
            st.link_button("Má»Ÿ Grafana", build_grafana_url(grafana_user), width="stretch")
        with dashboard:
            components.iframe(build_grafana_url(grafana_user), height=720, scrolling=True)
            st.caption("Náº¿u iframe khÃ´ng hiá»ƒn thá»‹, báº¥m Má»Ÿ Grafana Ä‘á»ƒ trÃ¬nh chiáº¿u trá»±c tiáº¿p.")

    with model_tab:
        metrics = load_model_metrics()
        summary_columns = st.columns(4, gap="small")
        summary_values = [
            ("MÃ´ hÃ¬nh", "Spark Random Forest"),
            ("Äá»™ chÃ­nh xÃ¡c", metrics_percentage(metrics, "accuracy") if metrics else "ChÆ°a cÃ³"),
            ("DÃ²ng train", metrics.get("train_records", "ChÆ°a cÃ³") if metrics else "ChÆ°a cÃ³"),
            ("DÃ²ng test", metrics.get("test_records", "ChÆ°a cÃ³") if metrics else "ChÆ°a cÃ³"),
        ]
        for column, (label, value) in zip(summary_columns, summary_values):
            with column:
                render_kpi_card(label, value)

        action_columns = st.columns([1.2, 1, 1.2, 3], gap="small")
        if action_columns[0].button("Huáº¥n luyá»‡n Spark Random Forest", type="primary", width="stretch"):
            with st.spinner("Äang huáº¥n luyá»‡n Spark Random Forest..."):
                train_random_forest()
            st.rerun()
        if action_columns[1].button("Táº£i láº¡i metrics", width="stretch"):
            load_model_metrics.clear()
            st.rerun()
        if action_columns[2].button("Hiá»‡n Ä‘Æ°á»ng dáº«n model", width="stretch"):
            st.info(f"Model: {MODEL_PATH}")

        if not metrics:
            render_empty_state(
                "ChÆ°a cÃ³ metrics cá»§a mÃ´ hÃ¬nh.",
                "Báº¥m Huáº¥n luyá»‡n Spark Random Forest sau khi Gold Ä‘Ã£ cÃ³ dá»¯ liá»‡u.",
            )
        if (
            st.session_state.get("last_error_log")
            and st.session_state.get("last_error_action") == "TRAIN_MODEL"
        ):
            with st.expander("Log lá»—i train gáº§n nháº¥t", expanded=True):
                render_copyable_log(st.session_state.last_error_log, "Sao chÃ©p log lá»—i")

        report_tab, feature_tab, note_tab = st.tabs(
            ["BÃ¡o cÃ¡o phÃ¢n loáº¡i", "Äá»™ quan trá»ng Ä‘áº·c trÆ°ng", "LÆ°u Ã½ y táº¿"]
        )
        with report_tab:
            report = metrics.get("classification_report", {}) if metrics else {}
            rows = []
            for label, values in report.items():
                if isinstance(values, dict):
                    rows.append(
                        {
                            "NhÃ£n": label,
                            "Precision": values.get("precision"),
                            "Recall": values.get("recall"),
                            "F1-score": values.get("f1-score"),
                            "Support": values.get("support"),
                        }
                    )
            if rows:
                frame = pd.DataFrame(rows)
                st.dataframe(
                    frame.style.format(
                        {"Precision": "{:.2f}", "Recall": "{:.2f}", "F1-score": "{:.2f}", "Support": "{:.0f}"}
                    ),
                    hide_index=True,
                    width="stretch",
                )
            else:
                render_empty_state("ChÆ°a cÃ³ classification report.", "HÃ£y train model Ä‘á»ƒ sinh metrics.")

        with feature_tab:
            importance = metrics.get("feature_importance", []) if metrics else []
            if importance:
                frame = pd.DataFrame(importance)
                chart = px.bar(
                    frame.sort_values("Importance"),
                    x="Importance",
                    y="Feature",
                    orientation="h",
                    color_discrete_sequence=["#36C7CD"],
                )
                left, right = st.columns([1.45, 1], gap="large")
                with left:
                    st.plotly_chart(style_chart(chart, 320), width="stretch")
                with right:
                    st.dataframe(frame.style.format({"Importance": "{:.2%}"}), hide_index=True, width="stretch")
            else:
                render_empty_state("ChÆ°a cÃ³ feature importance.", "HÃ£y train model sau khi pipeline sinh Gold.")

        with note_tab:
            render_notice(MEDICAL_WARNING)
            st.markdown(
                "MÃ´ hÃ¬nh nÃ y chá»‰ chá»©ng minh luá»“ng ML trÃªn dá»¯ liá»‡u Gold. "
                "KhÃ´ng diá»…n giáº£i káº¿t quáº£ nhÆ° dá»± Ä‘oÃ¡n bá»‡nh tháº­t hay tÆ° váº¥n y khoa."
            )


def format_count(value: Any) -> str:
    if value is None or value == "":
        return "ChÆ°a cÃ³"
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return str(value)


def format_bytes(value: Any) -> str:
    try:
        size = float(value)
    except (TypeError, ValueError):
        return "0 B"
    units = ["B", "KB", "MB", "GB"]
    index = 0
    while size >= 1024 and index < len(units) - 1:
        size /= 1024
        index += 1
    return f"{size:.2f} {units[index]}"


def latest_per_model(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty or "model_key" not in frame.columns:
        return frame
    sort_col = "created_at" if "created_at" in frame.columns else frame.columns[0]
    return frame.sort_values(sort_col, ascending=False).drop_duplicates("model_key", keep="first")


def render_overview_research_page() -> None:
    render_page_header(
        "Tá»•ng quan há»‡ thá»‘ng",
        "MÃ´ phá»ng ná»n táº£ng giÃ¡m sÃ¡t sá»©c khá»e cÃ³ traceability theo hÆ°á»›ng DeltaTrace.",
        "Overview",
    )

    raw_sample = load_raw_sample()
    bronze_info = layer_overview(BRONZE_DIR)
    silver_info = layer_overview(SILVER_DIR)
    gold_info = layer_overview(GOLD_DIR)
    model_runs = load_model_runs()
    summary = load_latest_model_summary()
    benchmark = load_benchmark_results()
    current_run = load_current_run_id() or "ChÆ°a cÃ³"

    best_accuracy = summary.get("best_accuracy", {}) if summary else {}
    best_model = best_accuracy.get("model_name", "ChÆ°a cÃ³")
    best_acc_value = best_accuracy.get("accuracy")
    best_acc_text = f"{best_acc_value * 100:.2f}%" if isinstance(best_acc_value, (int, float)) else "ChÆ°a cÃ³"

    first_row = st.columns(5, gap="small")
    overview_metrics = [
        ("Raw records", DOCUMENTED_DATASET["rows"], "CSV nguá»“n"),
        ("Raw users", DOCUMENTED_DATASET["users"], "NgÆ°á»i dÃ¹ng"),
        ("Gold records", format_count(gold_info["row_count"]), gold_info["row_note"] or "Táº§ng Gold"),
        ("Run hiá»‡n táº¡i", current_run, "current_run_id/latest"),
        ("Best model", best_model, best_acc_text),
    ]
    for column, (label, value, caption) in zip(first_row, overview_metrics):
        with column:
            render_kpi_card(label, value, caption)

    second_row = st.columns(5, gap="small")
    second_metrics = [
        ("Bronze files", bronze_info["file_count"], format_bytes(bronze_info["total_size_bytes"])),
        ("Silver files", silver_info["file_count"], format_bytes(silver_info["total_size_bytes"])),
        ("Gold files", gold_info["file_count"], format_bytes(gold_info["total_size_bytes"])),
        ("Model runs", len(model_runs), "data/models/model_runs.jsonl"),
        ("Benchmark runs", len(benchmark), "data/runs/benchmark_results.csv"),
    ]
    for column, (label, value, caption) in zip(second_row, second_metrics):
        with column:
            render_kpi_card(label, value, caption)

    section_heading("MÃ´ táº£ pipeline")
    st.markdown(
        "Pipeline mÃ´ phá»ng luá»“ng dá»¯ liá»‡u sá»©c khá»e tá»« thiáº¿t bá»‹ Ä‘eo: "
        "`CSV -> Kafka -> Spark Streaming -> Bronze/Silver/Gold -> PostgreSQL/Grafana -> Machine Learning`."
    )
    st.code(
        "Raw CSV -> Kafka -> Spark -> Bronze -> Silver -> Gold -> PostgreSQL -> Grafana/ML",
        language="text",
    )

    section_heading("Tráº¡ng thÃ¡i service")
    statuses = get_pipeline_status()
    for row_start in range(0, len(statuses), 3):
        columns = st.columns(3, gap="medium")
        for column, service in zip(columns, statuses[row_start : row_start + 3]):
            with column:
                translated_service_card(service)

    if raw_sample.empty:
        render_empty_state("ChÆ°a Ä‘á»c Ä‘Æ°á»£c sample raw.", "Kiá»ƒm tra file CSV trong data/raw náº¿u cáº§n demo dá»¯ liá»‡u nguá»“n.")


def render_pipeline_control_research_page() -> None:
    render_page_header(
        "Äiá»u khiá»ƒn pipeline",
        "Start, stop, reset, sync PostgreSQL, train model vÃ  cháº¡y benchmark tá»« má»™t nÆ¡i.",
        "Control",
    )

    action_columns = st.columns([1, 1, 1, 1.15, 1.15, 1.15], gap="small")
    if action_columns[0].button("Start demo", type="primary", width="stretch", key="control_start_demo"):
        with st.spinner("Äang khá»Ÿi Ä‘á»™ng pipeline demo..."):
            start_demo()
        st.rerun()
    if action_columns[1].button("Stop demo", width="stretch", key="control_stop_demo"):
        with st.spinner("Äang dá»«ng pipeline demo..."):
            stop_demo()
        st.rerun()
    if action_columns[2].button("Sync PostgreSQL", width="stretch", key="control_sync_postgres"):
        with st.spinner("Äang Ä‘á»“ng bá»™ Gold sang PostgreSQL..."):
            sync_gold_to_postgres()
        st.rerun()
    if action_columns[3].button("Train all models", width="stretch", key="control_train_all"):
        with st.spinner("Äang train toÃ n bá»™ model kháº£ dá»¥ng..."):
            train_models("all")
        st.rerun()
    if action_columns[4].button("Run benchmark", width="stretch", key="control_benchmark"):
        with st.spinner("Äang ghi benchmark snapshot..."):
            run_benchmark_snapshot()
        st.rerun()
    if action_columns[5].button("Refresh", width="stretch", key="control_refresh"):
        clear_data_caches()
        st.rerun()

    st.markdown("#### Reset system")
    confirmed = st.checkbox(
        "TÃ´i hiá»ƒu thao tÃ¡c nÃ y sáº½ xÃ³a dá»¯ liá»‡u sinh ra trong Bronze/Silver/Gold, checkpoint vÃ  báº£ng PostgreSQL.",
        key="confirm_reset_research",
    )
    if st.button("Reset dá»¯ liá»‡u", disabled=not confirmed, key="control_reset_data"):
        with st.spinner("Äang reset dá»¯ liá»‡u demo..."):
            reset_data()
        st.rerun()

    section_heading("Live Demo Checklist")
    bronze_info = layer_overview(BRONZE_DIR)
    silver_info = layer_overview(SILVER_DIR)
    gold_info = layer_overview(GOLD_DIR)
    model_runs = load_model_runs()
    benchmark = load_benchmark_results()
    checklist = pd.DataFrame(
        [
            ("Reset dá»¯ liá»‡u", "CÃ³ log" if EVENT_FILE.exists() else "ChÆ°a cÃ³ log"),
            ("Start pipeline", "ÄÃ£ cÃ³ run" if load_current_run_id() else "ChÆ°a cÃ³ run"),
            ("Bronze cÃ³ file", "ÄÃ£ cÃ³" if bronze_info["file_count"] else "ChÆ°a cÃ³"),
            ("Silver cÃ³ file", "ÄÃ£ cÃ³" if silver_info["file_count"] else "ChÆ°a cÃ³"),
            ("Gold cÃ³ file", "ÄÃ£ cÃ³" if gold_info["file_count"] else "ChÆ°a cÃ³"),
            ("Sync PostgreSQL", "Kiá»ƒm tra Grafana/PostgreSQL" if gold_info["file_count"] else "Cáº§n Gold trÆ°á»›c"),
            ("Train model", "ÄÃ£ cÃ³ model run" if not model_runs.empty else "ChÆ°a train"),
            ("Benchmark", "ÄÃ£ cÃ³ benchmark" if not benchmark.empty else "ChÆ°a cÃ³"),
            ("Traceability", "CÃ³ metadata/log" if RUNS_PATH.exists() else "ChÆ°a cÃ³"),
        ],
        columns=["BÆ°á»›c demo", "Tráº¡ng thÃ¡i"],
    )
    st.dataframe(checklist, hide_index=True, width="stretch")

    if st.session_state.last_command_output:
        with st.expander("Output lá»‡nh gáº§n nháº¥t"):
            render_copyable_log(st.session_state.last_command_output, "Sao chÃ©p output")
    if st.session_state.last_error_log:
        with st.expander("Log lá»—i gáº§n nháº¥t", expanded=True):
            render_copyable_log(st.session_state.last_error_log, "Sao chÃ©p log lá»—i")


def render_layer_detail(layer_name: str, layer_path_text: str, explanation: str) -> None:
    info = layer_overview(layer_path_text)
    sample = load_layer_sample(layer_path_text, 120)
    cards = st.columns(4, gap="small")
    with cards[0]:
        render_kpi_card("Sá»‘ file", info["file_count"], layer_path_text)
    with cards[1]:
        render_kpi_card("Dung lÆ°á»£ng", format_bytes(info["total_size_bytes"]))
    with cards[2]:
        render_kpi_card("Sá»‘ dÃ²ng", format_count(info["row_count"]), info["row_note"])
    with cards[3]:
        render_kpi_card("Cáº­p nháº­t", info["latest_update"] or "ChÆ°a cÃ³")
    st.markdown(explanation)
    if not info["columns"]:
        render_empty_state(f"ChÆ°a cÃ³ dá»¯ liá»‡u {layer_name}.", "Cháº¡y Start Demo Ä‘á»ƒ sinh dá»¯ liá»‡u Medallion.")
        return
    with st.expander("Danh sÃ¡ch cá»™t", expanded=False):
        st.write(", ".join(info["columns"]))
    st.dataframe(sample, hide_index=True, width="stretch", height=320)


def render_medallion_research_page() -> None:
    render_page_header(
        "Dá»¯ liá»‡u Medallion",
        "Kiá»ƒm tra Bronze, Silver, Gold vÃ  cÃ¡c feature phÃ¢n tÃ­ch Ä‘Ã£ sinh ra.",
        "Medallion",
    )
    bronze_tab, silver_tab, gold_tab = st.tabs(["Bronze Layer", "Silver Layer", "Gold Layer"])
    with bronze_tab:
        render_layer_detail("Bronze", BRONZE_DIR, "Bronze lÆ°u dá»¯ liá»‡u gáº§n raw sau khi Spark Ä‘á»c vÃ  parse tá»« Kafka.")
    with silver_tab:
        render_layer_detail("Silver", SILVER_DIR, "Silver lÃ  dá»¯ liá»‡u Ä‘Ã£ lÃ m sáº¡ch, chuáº©n hÃ³a schema vÃ  xá»­ lÃ½ missing values.")
    with gold_tab:
        render_layer_detail("Gold", GOLD_DIR, "Gold lÃ  táº§ng phÃ¢n tÃ­ch, cÃ³ feature, nhÃ£n mÃ´ phá»ng vÃ  anomaly level.")
        gold_sample = load_layer_sample(GOLD_DIR, 5000)
        if gold_sample.empty:
            return
        chart_columns = st.columns(3, gap="medium")
        if "Health_Risk_Level" in gold_sample.columns:
            risk_counts = gold_sample["Health_Risk_Level"].value_counts().reset_index()
            risk_counts.columns = ["Health_Risk_Level", "Records"]
            with chart_columns[0]:
                st.plotly_chart(style_chart(px.bar(risk_counts, x="Health_Risk_Level", y="Records"), 280), width="stretch")
        if "steps_anomaly_level" in gold_sample.columns:
            steps_counts = gold_sample["steps_anomaly_level"].value_counts().reset_index()
            steps_counts.columns = ["steps_anomaly_level", "Records"]
            with chart_columns[1]:
                st.plotly_chart(style_chart(px.bar(steps_counts, x="steps_anomaly_level", y="Records"), 280), width="stretch")
        if "bpm_anomaly_level" in gold_sample.columns:
            bpm_counts = gold_sample["bpm_anomaly_level"].value_counts().reset_index()
            bpm_counts.columns = ["bpm_anomaly_level", "Records"]
            with chart_columns[2]:
                st.plotly_chart(style_chart(px.bar(bpm_counts, x="bpm_anomaly_level", y="Records"), 280), width="stretch")
        if {"id", "date", "steps"}.issubset(gold_sample.columns):
            user = st.selectbox("Chá»n user Ä‘á»ƒ xem steps/BPM", sorted(gold_sample["id"].dropna().astype(str).unique()))
            user_frame = gold_sample[gold_sample["id"].astype(str) == user].copy()
            if "hour" in user_frame.columns:
                user_frame["time_label"] = user_frame["date"].astype(str) + " " + user_frame["hour"].astype(str)
            else:
                user_frame["time_label"] = user_frame["date"].astype(str)
            line_cols = st.columns(2, gap="medium")
            with line_cols[0]:
                st.plotly_chart(style_chart(px.line(user_frame, x="time_label", y="steps"), 300), width="stretch")
            if "bpm" in user_frame.columns:
                with line_cols[1]:
                    st.plotly_chart(style_chart(px.line(user_frame, x="time_label", y="bpm"), 300), width="stretch")


def render_grafana_research_page() -> None:
    render_page_header("Dashboard Grafana", "TrÃ¬nh chiáº¿u dashboard vÃ  kiá»ƒm tra serving layer PostgreSQL.", "Grafana")
    controls = st.columns([1, 1, 1, 4], gap="small")
    if controls[0].button("Sync Gold", width="stretch", key="grafana_sync_gold"):
        with st.spinner("Äang Ä‘á»“ng bá»™ Gold sang PostgreSQL..."):
            sync_gold_to_postgres()
        st.rerun()
    if controls[1].button("Refresh", width="stretch", key="grafana_refresh"):
        clear_data_caches()
        st.rerun()
    controls[2].link_button("Má»Ÿ Grafana", GRAFANA_URL, width="stretch")
    st.caption("Náº¿u dashboard khÃ´ng hiá»‡n trong iframe, hÃ£y má»Ÿ Grafana trá»±c tiáº¿p á»Ÿ link phÃ­a trÃªn. ÄÄƒng nháº­p máº·c Ä‘á»‹nh: admin / admin.")
    components.iframe(build_grafana_url("All users"), height=760, scrolling=True)


def run_id_options() -> list[str]:
    options: set[str] = set()
    current = load_current_run_id()
    if current:
        options.add(current)
    runs = load_runs()
    if not runs.empty and "run_id" in runs.columns:
        options.update(runs["run_id"].dropna().astype(str).tolist())
    if RUNS_PATH.exists():
        options.update(path.name for path in RUNS_PATH.glob("RUN_*") if path.is_dir())
    return sorted(options, reverse=True)


def render_traceability_research_page() -> None:
    render_page_header("Traceability", "Metadata-based lineage tá»« run, data version, event log Ä‘áº¿n model run.", "Lineage")
    st.markdown(
        "Traceability trong há»‡ thá»‘ng nÃ y á»Ÿ má»©c metadata-based lineage: má»—i láº§n cháº¡y cÃ³ `run_id`, "
        "cÃ¡c layer cÃ³ metadata/version náº¿u Ä‘Æ°á»£c táº¡o, vÃ  model run Ä‘Æ°á»£c liÃªn káº¿t vá»›i pipeline run."
    )
    options = run_id_options()
    if not options:
        render_empty_state("ChÆ°a cÃ³ run metadata.", "HÃ£y start pipeline hoáº·c train model Ä‘á»ƒ táº¡o metadata.")
        return
    selected_run = st.selectbox("Chá»n run_id", options)
    summary = load_run_detail(selected_run)
    versions = load_data_versions(selected_run)
    model_runs = load_model_runs()
    tab_summary, tab_versions, tab_models, tab_events = st.tabs(["Run summary", "Data versions", "Model runs", "Events"])
    with tab_summary:
        if summary:
            st.json(summary)
        else:
            render_empty_state("ChÆ°a cÃ³ run_summary.json cho run nÃ y.", "Má»™t sá»‘ run cÅ© chá»‰ cÃ³ metadata dáº¡ng flat JSON.")
    with tab_versions:
        if versions:
            st.json(versions)
        else:
            layer_rows = []
            for layer, path_text in [("bronze", BRONZE_DIR), ("silver", SILVER_DIR), ("gold", GOLD_DIR)]:
                info = layer_overview(path_text)
                layer_rows.append(
                    {
                        "layer": layer,
                        "path": path_text,
                        "file_count": info["file_count"],
                        "row_count": info["row_count"],
                        "total_size": format_bytes(info["total_size_bytes"]),
                        "latest_update": info["latest_update"],
                    }
                )
            st.dataframe(pd.DataFrame(layer_rows), hide_index=True, width="stretch")
            st.caption("Fallback: hiá»ƒn thá»‹ snapshot hiá»‡n táº¡i vÃ¬ chÆ°a cÃ³ data_versions.json.")
    with tab_models:
        if model_runs.empty:
            render_empty_state("ChÆ°a cÃ³ model_runs.jsonl.", "Train model Ä‘á»ƒ táº¡o model run metadata.")
        else:
            related = pd.DataFrame()
            if "pipeline_run_id" in model_runs.columns:
                related = model_runs[model_runs["pipeline_run_id"].astype(str) == selected_run]
            st.dataframe(related if not related.empty else model_runs.head(20), hide_index=True, width="stretch")
    with tab_events:
        events = load_events(80)
        if events:
            st.code("\n".join(events), language="text")
        else:
            render_empty_state("ChÆ°a cÃ³ event log.", "CÃ¡c hÃ nh Ä‘á»™ng start/stop/train/benchmark sáº½ xuáº¥t hiá»‡n táº¡i Ä‘Ã¢y.")


def render_benchmark_research_page() -> None:
    render_page_header("Benchmark", "Äá»c benchmark_results.csv vÃ  hiá»ƒn thá»‹ latency snapshot trong mÃ´i trÆ°á»ng local.", "Benchmark")
    controls = st.columns([1, 1, 4], gap="small")
    if controls[0].button("Run benchmark", type="primary", width="stretch", key="benchmark_run"):
        with st.spinner("Äang cháº¡y benchmark snapshot..."):
            run_benchmark_snapshot()
        st.rerun()
    if controls[1].button("Refresh", width="stretch", key="benchmark_refresh"):
        clear_data_caches()
        st.rerun()

    frame = load_benchmark_results()
    if frame.empty:
        render_empty_state(
            "ChÆ°a cÃ³ benchmark_results.csv.",
            "Cháº¡y scripts/4_run_benchmark.ps1 hoáº·c báº¥m Run benchmark sau khi pipeline cÃ³ Gold data.",
        )
        return
    st.dataframe(frame.sort_values("benchmark_id", ascending=False), hide_index=True, width="stretch")
    metric_cols = st.columns(4, gap="small")
    total_latency = pd.to_numeric(frame.get("total_latency_seconds"), errors="coerce")
    with metric_cols[0]:
        render_kpi_card("Latency trung bÃ¬nh", f"{total_latency.mean():.2f}s" if total_latency.notna().any() else "ChÆ°a cÃ³")
    with metric_cols[1]:
        fastest = frame.loc[total_latency.idxmin(), "scenario_name"] if total_latency.notna().any() else "ChÆ°a cÃ³"
        render_kpi_card("Nhanh nháº¥t", fastest)
    with metric_cols[2]:
        slowest = frame.loc[total_latency.idxmax(), "scenario_name"] if total_latency.notna().any() else "ChÆ°a cÃ³"
        render_kpi_card("Cháº­m nháº¥t", slowest)
    with metric_cols[3]:
        render_kpi_card("Records lá»›n nháº¥t", format_count(frame.get("gold_row_count", pd.Series(dtype=float)).max()))
    if "scenario_name" in frame.columns and "total_latency_seconds" in frame.columns:
        st.plotly_chart(style_chart(px.bar(frame, x="scenario_name", y="total_latency_seconds", color="status"), 340), width="stretch")
    st.info("Benchmark nÃ y Ä‘o báº±ng chá»©ng latency trong mÃ´i trÆ°á»ng local, khÃ´ng Ä‘áº¡i diá»‡n cho production.")


def render_machine_learning_research_page() -> None:
    render_page_header("Machine Learning", "Train nhiá»u model trÃªn táº§ng Gold vÃ  lÆ°u model run metadata.", "ML")
    gold_info = layer_overview(GOLD_DIR)
    model_runs = load_model_runs()
    cards = st.columns(4, gap="small")
    with cards[0]:
        render_kpi_card("Gold records", format_count(gold_info["row_count"]))
    with cards[1]:
        render_kpi_card("Gold files", gold_info["file_count"])
    with cards[2]:
        render_kpi_card("Model runs", len(model_runs))
    with cards[3]:
        render_kpi_card("Target", "Health_Risk_Level")

    selected_labels = st.multiselect("Chá»n model cáº§n train", list(MODEL_OPTIONS.values()), default=["Spark Random Forest"])
    selected_keys = [key for key, label in MODEL_OPTIONS.items() if label in selected_labels]
    actions = st.columns([1.2, 1.2, 1, 3], gap="small")
    if actions[0].button("Train selected", type="primary", width="stretch", key="ml_train_selected"):
        with st.spinner("Äang train model Ä‘Ã£ chá»n..."):
            train_models(selected_keys)
        st.rerun()
    if actions[1].button("Train all models", width="stretch", key="ml_train_all"):
        with st.spinner("Äang train toÃ n bá»™ model kháº£ dá»¥ng..."):
            train_models("all")
        st.rerun()
    if actions[2].button("Refresh", width="stretch", key="ml_refresh"):
        clear_data_caches()
        st.rerun()

    render_notice(MEDICAL_WARNING)
    if model_runs.empty:
        render_empty_state("ChÆ°a cÃ³ model run.", "Train model Ä‘á»ƒ táº¡o model_runs.jsonl vÃ  artifact.")
        return
    latest = model_runs.iloc[0]
    st.markdown("#### Káº¿t quáº£ train gáº§n nháº¥t")
    summary_cols = st.columns(5, gap="small")
    values = [
        ("Model", latest.get("model_name", "")),
        ("Accuracy", f"{latest.get('accuracy', 0) * 100:.2f}%" if pd.notna(latest.get("accuracy")) else "ChÆ°a cÃ³"),
        ("Macro F1", f"{latest.get('macro_f1', 0) * 100:.2f}%" if pd.notna(latest.get("macro_f1")) else "ChÆ°a cÃ³"),
        ("Train", latest.get("train_records", "")),
        ("Test", latest.get("test_records", "")),
    ]
    for column, (label, value) in zip(summary_cols, values):
        with column:
            render_kpi_card(label, value)
    st.dataframe(model_runs.head(20), hide_index=True, width="stretch")
    if isinstance(latest.get("classification_report"), dict):
        with st.expander("Classification report gáº§n nháº¥t"):
            st.json(latest.get("classification_report"))
    if isinstance(latest.get("feature_importance"), list) and latest.get("feature_importance"):
        importance = pd.DataFrame(latest.get("feature_importance"))
        st.plotly_chart(style_chart(px.bar(importance.head(15), x="Importance", y="Feature", orientation="h"), 360), width="stretch")


def render_model_comparison_research_page() -> None:
    render_page_header("So sÃ¡nh mÃ´ hÃ¬nh", "So sÃ¡nh accuracy, macro F1 vÃ  artifact cá»§a cÃ¡c model Ä‘Ã£ train.", "Comparison")
    controls = st.columns([1, 4], gap="small")
    if controls[0].button("Refresh", width="stretch", key="comparison_refresh"):
        clear_data_caches()
        st.rerun()
    frame = load_model_comparison()
    if frame.empty:
        render_empty_state("ChÆ°a cÃ³ dá»¯ liá»‡u so sÃ¡nh model.", "VÃ o tab Machine Learning vÃ  train Ã­t nháº¥t má»™t model.")
        return
    st.dataframe(frame, hide_index=True, width="stretch")
    latest = latest_per_model(frame)
    if latest.empty:
        return
    best_acc = latest.sort_values("accuracy", ascending=False).iloc[0]
    best_f1 = latest.sort_values("macro_f1", ascending=False).iloc[0]
    cols = st.columns(2, gap="medium")
    with cols[0]:
        render_kpi_card("Best accuracy", best_acc.get("model_name"), f"{best_acc.get('accuracy', 0) * 100:.2f}%")
    with cols[1]:
        render_kpi_card("Best macro F1", best_f1.get("model_name"), f"{best_f1.get('macro_f1', 0) * 100:.2f}%")
    chart_cols = st.columns(2, gap="medium")
    with chart_cols[0]:
        st.plotly_chart(style_chart(px.bar(latest, x="model_name", y="accuracy"), 340), width="stretch")
    with chart_cols[1]:
        st.plotly_chart(style_chart(px.bar(latest, x="model_name", y="macro_f1"), 340), width="stretch")
    st.info("Cac model trong bang duoc train bang Spark MLlib. Neu accuracy/macro F1 thap, nhan mo phong hoac feature hien tai can duoc cai thien.")


def demo_summary_text() -> str:
    comparison = load_model_comparison()
    benchmark = load_benchmark_results()
    model_sentence = "ChÆ°a cÃ³ káº¿t quáº£ so sÃ¡nh model."
    if not comparison.empty and "accuracy" in comparison.columns:
        latest = latest_per_model(comparison)
        if not latest.empty:
            best = latest.sort_values("accuracy", ascending=False).iloc[0]
            model_sentence = (
                f"Model tá»‘t nháº¥t theo accuracy hiá»‡n táº¡i lÃ  {best.get('model_name')} "
                f"vá»›i accuracy khoáº£ng {best.get('accuracy', 0) * 100:.2f}%."
            )
    benchmark_sentence = "ChÆ°a cÃ³ benchmark latency."
    if not benchmark.empty and "total_latency_seconds" in benchmark.columns:
        latency = pd.to_numeric(benchmark["total_latency_seconds"], errors="coerce")
        if latency.notna().any():
            benchmark_sentence = f"Benchmark local ghi nháº­n latency trung bÃ¬nh khoáº£ng {latency.mean():.2f} giÃ¢y."
    return (
        "NghiÃªn cá»©u nÃ y xÃ¢y dá»±ng má»™t pipeline Big Data gáº§n thá»i gian thá»±c cho dá»¯ liá»‡u Fitbit/SEMA. "
        "Há»‡ thá»‘ng mÃ´ phá»ng luá»“ng dá»¯ liá»‡u tá»« Kafka Ä‘áº¿n Spark Structured Streaming, tá»• chá»©c dá»¯ liá»‡u "
        "theo Bronze/Silver/Gold, phá»¥c vá»¥ dashboard qua PostgreSQL/Grafana vÃ  tÃ­ch há»£p nhiá»u mÃ´ hÃ¬nh "
        "ML trÃªn táº§ng Gold. So vá»›i Ä‘á»‹nh hÆ°á»›ng DeltaTrace, há»‡ thá»‘ng tÃ¡i hiá»‡n cÃ¡c thÃ nh pháº§n chÃ­nh á»Ÿ "
        "quy mÃ´ local: streaming ingestion, Medallion data layer, traceability metadata, benchmark "
        f"latency vÃ  model comparison. {benchmark_sentence} {model_sentence} "
        "Tuy nhiÃªn, Ä‘Ã¢y váº«n lÃ  há»‡ thá»‘ng mÃ´ phá»ng nghiÃªn cá»©u, khÃ´ng pháº£i ná»n táº£ng y táº¿ production hay "
        "cÃ´ng cá»¥ cháº©n Ä‘oÃ¡n y khoa."
    )


def render_report_conclusion_page() -> None:
    render_page_header("BÃ¡o cÃ¡o & Káº¿t luáº­n demo", "Ná»™i dung tÃ³m táº¯t Ä‘á»ƒ Ä‘á»c khi báº£o vá»‡ vÃ  ká»‹ch báº£n demo Ä‘á» xuáº¥t.", "Defense")
    st.markdown("#### Ká»‹ch báº£n demo Ä‘á» xuáº¥t")
    demo_steps = pd.DataFrame(
        [
            ("1", "Má»Ÿ Tá»•ng quan há»‡ thá»‘ng Ä‘á»ƒ giá»›i thiá»‡u kiáº¿n trÃºc."),
            ("2", "Reset system náº¿u cáº§n báº¯t Ä‘áº§u láº¡i tá»« Ä‘áº§u."),
            ("3", "Start demo pipeline."),
            ("4", "Chuyá»ƒn sang Dá»¯ liá»‡u Medallion Ä‘á»ƒ chá»©ng minh Bronze/Silver/Gold."),
            ("5", "Má»Ÿ Dashboard Grafana Ä‘á»ƒ xem trá»±c quan hÃ³a."),
            ("6", "Má»Ÿ Traceability Ä‘á»ƒ xem run_id, metadata vÃ  log."),
            ("7", "Cháº¡y hoáº·c xem Benchmark latency."),
            ("8", "Train all models."),
            ("9", "VÃ o So sÃ¡nh mÃ´ hÃ¬nh Ä‘á»ƒ chá»‰ ra model tá»‘t nháº¥t."),
            ("10", "Äá»c káº¿t luáº­n vÃ  nháº¥n máº¡nh giá»›i háº¡n y khoa."),
        ],
        columns=["BÆ°á»›c", "Ná»™i dung"],
    )
    st.dataframe(demo_steps, hide_index=True, width="stretch")
    st.markdown("#### Káº¿t luáº­n tá»± Ä‘á»™ng")
    conclusion = demo_summary_text()
    render_copyable_log(conclusion, "Sao chÃ©p káº¿t luáº­n")
    if st.button("Export demo summary to markdown", width="stretch"):
        preferred = PROJECT_ROOT / "docs" / "report" / "generated_demo_summary.md"
        fallback = DATA_DIR / "runs" / "generated_demo_summary.md"
        target = preferred if preferred.parent.exists() else fallback
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text("# Demo summary\n\n" + conclusion + "\n", encoding="utf-8")
            st.success(f"ÄÃ£ export: {target}")
        except OSError as exc:
            st.error(f"KhÃ´ng export Ä‘Æ°á»£c: {exc}")
    render_notice(MEDICAL_WARNING)


# 9. Main router


def initialize_session_state() -> None:
    valid_pages = {page for page, _, _ in MENU_ITEMS}
    if "page" not in st.session_state or st.session_state.page not in valid_pages:
        st.session_state.page = "Tá»•ng quan há»‡ thá»‘ng"
    if "logs" not in st.session_state:
        st.session_state.logs = []
    if "last_command_output" not in st.session_state:
        st.session_state.last_command_output = ""
    if "last_error_log" not in st.session_state:
        st.session_state.last_error_log = ""
    if "last_error_action" not in st.session_state:
        st.session_state.last_error_action = ""
    if "start_demo_diagnostics" not in st.session_state:
        st.session_state.start_demo_diagnostics = []
    if "runtime_log_output" not in st.session_state:
        st.session_state.runtime_log_output = ""
    if "runtime_log_label" not in st.session_state:
        st.session_state.runtime_log_label = "Log runtime"
    if "clear_confirm_reset" not in st.session_state:
        st.session_state.clear_confirm_reset = False
    if "current_run_id" not in st.session_state:
        st.session_state.current_run_id = None


def main() -> None:
    initialize_session_state()
    inject_custom_css()
    render_sidebar()

    routes = {
        "Tá»•ng quan há»‡ thá»‘ng": render_overview_research_page,
        "Äiá»u khiá»ƒn pipeline": render_pipeline_control_research_page,
        "Dá»¯ liá»‡u Medallion": render_medallion_research_page,
        "Dashboard Grafana": render_grafana_research_page,
        "Traceability": render_traceability_research_page,
        "Benchmark": render_benchmark_research_page,
        "Machine Learning": render_machine_learning_research_page,
        "So sÃ¡nh mÃ´ hÃ¬nh": render_model_comparison_research_page,
        "BÃ¡o cÃ¡o & Káº¿t luáº­n demo": render_report_conclusion_page,
    }
    routes.get(st.session_state.page, render_overview_research_page)()


if __name__ == "__main__":
    main()



"""
dashboard.py — Browser tab
Live dashboard showing:
  1. Real-time queue depth graph (rises during spike, drains steadily)
  2. Side-by-side comparison: Without SQS (crash) vs With SQS (smooth)

Opens at http://localhost:8050

Usage:
    python dashboard.py
"""

import boto3
import threading
import time
import collections
from datetime import datetime

import dash
from dash import dcc, html
from dash.dependencies import Input, Output
import plotly.graph_objs as go

import config

# ─────────────────────────────────────────────
# Background thread — polls SQS every 2 seconds
# ─────────────────────────────────────────────
sqs = boto3.client("sqs", region_name=config.AWS_REGION)

MAX_POINTS  = 120                          # 4 minutes of history at 2s interval
timestamps  = collections.deque(maxlen=MAX_POINTS)
depths      = collections.deque(maxlen=MAX_POINTS)
lock        = threading.Lock()
peak_depth  = 0
total_processed = 0


def poll_queue():
    global peak_depth, total_processed
    while True:
        try:
            attrs = sqs.get_queue_attributes(
                QueueUrl=config.QUEUE_URL,
                AttributeNames=[
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesNotVisible",
                ]
            )
            visible   = int(attrs["Attributes"]["ApproximateNumberOfMessages"])
            in_flight = int(attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"])
            depth     = visible + in_flight

            with lock:
                timestamps.append(datetime.now().strftime("%H:%M:%S"))
                depths.append(depth)
                if depth > peak_depth:
                    peak_depth = depth

        except Exception as e:
            print(f"[poller] SQS error: {e}")

        time.sleep(2)


poller = threading.Thread(target=poll_queue, daemon=True)
poller.start()


# ─────────────────────────────────────────────
# Dash app
# ─────────────────────────────────────────────
app = dash.Dash(__name__)
app.title = "SQS Flash Sale Demo"

# Colours
BG       = "#0f1117"
CARD     = "#1a1d2e"
ACCENT   = "#7c3aed"
GREEN    = "#10b981"
RED      = "#ef4444"
YELLOW   = "#f59e0b"
TEXT     = "#e2e8f0"
MUTED    = "#64748b"

CARD_STYLE = {
    "background": CARD,
    "borderRadius": "12px",
    "padding": "24px",
    "marginBottom": "16px",
}

app.layout = html.Div(
    style={"background": BG, "minHeight": "100vh", "padding": "24px", "fontFamily": "monospace"},
    children=[

        # ── Header ──
        html.Div([
            html.H1("⚡ Flash Sale — SQS Decoupling Demo",
                    style={"color": TEXT, "margin": 0, "fontSize": "22px"}),
            html.P(f"Queue: {config.QUEUE_NAME}  ·  Region: {config.AWS_REGION}  ·  "
                   f"Producer: {config.PRODUCER_BURST_RPS} orders/sec spike  ·  "
                   f"Consumer: {config.CONSUMER_RPS} orders/sec steady",
                   style={"color": MUTED, "margin": "4px 0 0", "fontSize": "13px"}),
        ], style={**CARD_STYLE, "marginBottom": "16px"}),

        # ── Live stats row ──
        html.Div([
            html.Div([
                html.P("Queue Depth", style={"color": MUTED, "margin": 0, "fontSize": "13px"}),
                html.H2(id="stat-depth", children="—",
                        style={"color": YELLOW, "margin": "4px 0 0", "fontSize": "36px"}),
            ], style={**CARD_STYLE, "flex": 1, "textAlign": "center", "marginBottom": 0, "marginRight": "12px"}),

            html.Div([
                html.P("Peak Depth", style={"color": MUTED, "margin": 0, "fontSize": "13px"}),
                html.H2(id="stat-peak", children="—",
                        style={"color": RED, "margin": "4px 0 0", "fontSize": "36px"}),
            ], style={**CARD_STYLE, "flex": 1, "textAlign": "center", "marginBottom": 0, "marginRight": "12px"}),

            html.Div([
                html.P("Status", style={"color": MUTED, "margin": 0, "fontSize": "13px"}),
                html.H2(id="stat-status", children="—",
                        style={"color": GREEN, "margin": "4px 0 0", "fontSize": "24px"}),
            ], style={**CARD_STYLE, "flex": 1, "textAlign": "center", "marginBottom": 0}),

        ], style={"display": "flex", "marginBottom": "16px"}),

        # ── Live queue depth graph ──
        html.Div([
            html.P("Live Queue Depth", style={"color": MUTED, "margin": "0 0 12px", "fontSize": "13px"}),
            dcc.Graph(id="depth-graph", style={"height": "260px"},
                      config={"displayModeBar": False}),
        ], style=CARD_STYLE),

        # ── Comparison: Without vs With SQS ──
        html.Div([
            html.P("Without SQS  vs  With SQS (decoupled)",
                   style={"color": MUTED, "margin": "0 0 16px", "fontSize": "13px"}),
            html.Div([

                # Without SQS
                html.Div([
                    html.H3("❌ Without SQS", style={"color": RED, "margin": "0 0 12px"}),
                    dcc.Graph(id="no-sqs-graph", style={"height": "200px"},
                              config={"displayModeBar": False}),
                    html.Div(id="no-sqs-label",
                             style={"color": RED, "textAlign": "center",
                                    "marginTop": "8px", "fontSize": "14px", "fontWeight": "bold"}),
                ], style={"flex": 1, "marginRight": "16px"}),

                # With SQS
                html.Div([
                    html.H3("✅ With SQS", style={"color": GREEN, "margin": "0 0 12px"}),
                    dcc.Graph(id="sqs-graph", style={"height": "200px"},
                              config={"displayModeBar": False}),
                    html.Div(id="sqs-label",
                             style={"color": GREEN, "textAlign": "center",
                                    "marginTop": "8px", "fontSize": "14px", "fontWeight": "bold"}),
                ], style={"flex": 1}),

            ], style={"display": "flex"}),
        ], style=CARD_STYLE),

        # Polling interval
        dcc.Interval(id="interval", interval=2000, n_intervals=0),
    ]
)


# ─────────────────────────────────────────────
# Callbacks
# ─────────────────────────────────────────────
@app.callback(
    Output("depth-graph",  "figure"),
    Output("no-sqs-graph", "figure"),
    Output("sqs-graph",    "figure"),
    Output("stat-depth",   "children"),
    Output("stat-peak",    "children"),
    Output("stat-status",  "children"),
    Output("stat-status",  "style"),
    Output("no-sqs-label", "children"),
    Output("sqs-label",    "children"),
    Input("interval", "n_intervals"),
)
def update(_n):
    with lock:
        ts  = list(timestamps)
        dep = list(depths)

    current = dep[-1] if dep else 0
    peak    = peak_depth

    # ── Status label ──
    if current == 0:
        status       = "✓ Queue Empty"
        status_style = {"color": GREEN, "margin": "4px 0 0", "fontSize": "22px"}
    elif current < 10:
        status       = "⬇ Draining"
        status_style = {"color": YELLOW, "margin": "4px 0 0", "fontSize": "22px"}
    else:
        status       = "🔥 Spike Absorbed"
        status_style = {"color": YELLOW, "margin": "4px 0 0", "fontSize": "22px"}

    # ── Live depth graph ──
    depth_fig = go.Figure()
    if dep:
        # Fill area under curve
        depth_fig.add_trace(go.Scatter(
            x=ts, y=dep,
            fill="tozeroy",
            fillcolor="rgba(124,58,237,0.18)",
            line=dict(color=ACCENT, width=2.5),
            mode="lines",
            name="Queue depth",
            hovertemplate="%{x}<br>Depth: %{y}<extra></extra>",
        ))
        # Highlight peak
        peak_idx = dep.index(max(dep))
        depth_fig.add_trace(go.Scatter(
            x=[ts[peak_idx]], y=[dep[peak_idx]],
            mode="markers+text",
            marker=dict(color=RED, size=10),
            text=[f" Peak: {dep[peak_idx]}"],
            textposition="top right",
            textfont=dict(color=RED, size=12),
            showlegend=False,
        ))

    _apply_dark_layout(depth_fig, "Messages in queue")

    # ── Without SQS graph — simulated crash ──
    no_sqs_ts = ts or ["00:00"]
    crash_y   = []
    crashed   = False
    for i, d in enumerate(dep or [0]):
        if d > 20 and not crashed:
            crashed = True
        crash_y.append(0 if crashed else max(100 - i * 3, 0))

    no_sqs_fig = go.Figure()
    no_sqs_fig.add_trace(go.Scatter(
        x=no_sqs_ts, y=crash_y or [100],
        fill="tozeroy",
        fillcolor="rgba(239,68,68,0.15)",
        line=dict(color=RED, width=2),
        mode="lines",
        name="Service health",
        hovertemplate="%{x}<br>Health: %{y}%<extra></extra>",
    ))
    if crashed:
        no_sqs_fig.add_annotation(
            text="💥 SERVICE CRASHED",
            xref="paper", yref="paper",
            x=0.5, y=0.5,
            showarrow=False,
            font=dict(size=18, color=RED),
            bgcolor="rgba(239,68,68,0.15)",
            bordercolor=RED,
            borderwidth=1,
            borderpad=8,
        )
    _apply_dark_layout(no_sqs_fig, "Service health (%)")

    no_sqs_label = "💥 Crashed under spike load" if crashed else "⚠ Will crash when spike hits"

    # ── With SQS graph — smooth throughput ──
    sqs_fig = go.Figure()
    smooth_y = [config.CONSUMER_RPS * 10] * len(ts) if ts else [config.CONSUMER_RPS * 10]
    sqs_fig.add_trace(go.Scatter(
        x=ts or ["00:00"], y=smooth_y,
        fill="tozeroy",
        fillcolor="rgba(16,185,129,0.15)",
        line=dict(color=GREEN, width=2.5),
        mode="lines",
        name="Throughput",
        hovertemplate="%{x}<br>Throughput: steady<extra></extra>",
    ))
    _apply_dark_layout(sqs_fig, "Consumer throughput")

    sqs_label = "✅ Processing steadily — queue absorbs the spike"

    return (
        depth_fig, no_sqs_fig, sqs_fig,
        str(current), str(peak),
        status, status_style,
        no_sqs_label, sqs_label,
    )


def _apply_dark_layout(fig: go.Figure, ytitle: str) -> None:
    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor ="rgba(0,0,0,0)",
        font=dict(color=TEXT, family="monospace", size=11),
        margin=dict(l=40, r=16, t=8, b=40),
        showlegend=False,
        xaxis=dict(
            gridcolor="#1e293b",
            linecolor="#334155",
            tickfont=dict(size=10),
            nticks=6,
        ),
        yaxis=dict(
            gridcolor="#1e293b",
            linecolor="#334155",
            tickfont=dict(size=10),
            title=ytitle,
            titlefont=dict(size=11),
            rangemode="tozero",
        ),
    )


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
if __name__ == "__main__":
    print(f"\n  Dashboard → http://localhost:{config.DASHBOARD_PORT}")
    print(f"  Queue    → {config.QUEUE_NAME}  ({config.AWS_REGION})")
    print(f"  Polling every 2 seconds\n")
    app.run(debug=False, port=config.DASHBOARD_PORT)

import streamlit as st
import sqlite3
import requests
import pandas as pd
import time
import threading
import urllib.parse
import plotly.express as px
from datetime import datetime, timedelta
import json
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# 配置区
# =========================================================

DB_FILE = 'clash_nodes_log.db'

CLASH_API = 'http://127.0.0.1:9097'
CLASH_SECRET = '123'

TEST_URL = 'http://www.gstatic.com/generate_204'

INTERVAL = 30
REQUEST_TIMEOUT = 6
MAX_WORKERS = 20

RETENTION_DAYS = 30

HEADERS = {}
if CLASH_SECRET:
    HEADERS["Authorization"] = f"Bearer {CLASH_SECRET}"

# =========================================================
# 数据库初始化与安全连接管理
# =========================================================

def get_db_connection():
    conn = sqlite3.connect(
        DB_FILE,
        check_same_thread=False
    )
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    return conn

def init_db():
    conn = get_db_connection()
    try:
        c = conn.cursor()
        c.execute("""
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp DATETIME NOT NULL,
            node TEXT NOT NULL,
            delay INTEGER,
            success INTEGER,
            loss INTEGER
        )
        """)
        c.execute("""
        CREATE INDEX IF NOT EXISTS idx_logs_time_node
        ON logs(timestamp, node)
        """)
        c.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """)
        conn.commit()
    finally:
        conn.close()

init_db()

# =========================================================
# 配置读写
# =========================================================

def get_active_nodes():
    conn = get_db_connection()
    try:
        c = conn.cursor()
        c.execute("SELECT value FROM settings WHERE key='active_nodes'")
        row = c.fetchone()
        if row:
            try:
                return json.loads(row[0])
            except:
                return []
        return []
    finally:
        conn.close()

def set_active_nodes(nodes):
    conn = get_db_connection()
    try:
        c = conn.cursor()
        c.execute("""
        INSERT OR REPLACE INTO settings (key, value)
        VALUES ('active_nodes', ?)
        """, (json.dumps(nodes),))
        conn.commit()
    finally:
        conn.close()

# =========================================================
# Clash API
# =========================================================

SUPPORTED_TYPES = [
    'Shadowsocks', 'Vmess', 'Trojan', 'SSR', 
    'WireGuard', 'Hysteria2', 'Vless', 'TUIC'
]

def get_proxies():
    try:
        r = requests.get(
            f"{CLASH_API}/proxies",
            headers=HEADERS,
            timeout=REQUEST_TIMEOUT
        )
        if r.status_code != 200:
            return []
            
        data = r.json()
        nodes = []
        for k, v in data.get('proxies', {}).items():
            if v.get('type') in SUPPORTED_TYPES:
                nodes.append(k)
        return sorted(nodes)
    except Exception:
        return []

def ping_node(node):
    try:
        # 【重要修复】：节点名包含空格和特殊字符时，必须进行 URL 编码
        safe_node = urllib.parse.quote(node, safe='')
        
        r = requests.get(
            f"{CLASH_API}/proxies/{safe_node}/delay",
            params={
                "timeout": 5000,
                "url": TEST_URL
            },
            headers=HEADERS,
            timeout=REQUEST_TIMEOUT
        )

        if r.status_code != 200:
            return {"node": node, "success": 0, "delay": None, "loss": 1}

        data = r.json()
        delay = data.get("delay")

        if delay is None or delay <= 0:
            return {"node": node, "success": 0, "delay": None, "loss": 1}

        return {"node": node, "success": 1, "delay": delay, "loss": 0}

    except Exception:
        return {"node": node, "success": 0, "delay": None, "loss": 1}

# =========================================================
# 数据库写入
# =========================================================

def insert_logs(results):
    if not results:
        return

    conn = get_db_connection()
    try:
        c = conn.cursor()
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        rows = [
            (now, item["node"], item["delay"], item["success"], item["loss"])
            for item in results
        ]

        c.executemany("""
        INSERT INTO logs (timestamp, node, delay, success, loss)
        VALUES (?, ?, ?, ?, ?)
        """, rows)
        conn.commit()
    finally:
        conn.close()

def cleanup_old_logs():
    conn = get_db_connection()
    try:
        c = conn.cursor()
        c.execute(f"""
        DELETE FROM logs
        WHERE timestamp < datetime('now', '-{RETENTION_DAYS} day')
        """)
        conn.commit()
    finally:
        conn.close()

# =========================================================
# 后台监控
# =========================================================

def background_monitor():
    cleanup_counter = 0
    while True:
        current_nodes = get_active_nodes()
        if not current_nodes:
            time.sleep(5)
            continue

        results = []
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(ping_node, node): node for node in current_nodes}
            for future in as_completed(futures):
                try:
                    result = future.result()
                    results.append(result)
                except Exception:
                    pass

        insert_logs(results)
        
        cleanup_counter += 1
        # 大约每小时清理一次
        if cleanup_counter >= (3600 // INTERVAL):
            cleanup_old_logs()
            cleanup_counter = 0

        time.sleep(INTERVAL)

# 【重要修复】：利用 Streamlit 的缓存机制完美接管后台单例线程
@st.cache_resource
def start_monitor():
    thread = threading.Thread(target=background_monitor, daemon=True)
    thread.start()
    return thread

start_monitor()

# =========================================================
# Streamlit UI
# =========================================================

st.set_page_config(
    page_title="Clash 节点监控",
    layout="wide"
)

st.title("📡 Clash 节点监控平台")

# =========================================================
# 状态栏
# =========================================================
col1, col2 = st.columns([8, 2])

active_nodes = get_active_nodes()

with col1:
    if active_nodes:
        st.success(f"🟢 正在监控 {len(active_nodes)} 个节点")
    else:
        st.warning("🟡 当前未选择监控节点")

with col2:
    if st.button("🔄 刷新数据", use_container_width=True):
        st.rerun()

# =========================================================
# 侧边栏
# =========================================================

st.sidebar.header("⚙️ 节点配置")

available_nodes = get_proxies()

if not available_nodes:
    st.sidebar.error("无法连接 Clash API，请检查配置或应用状态。")
else:
    valid_defaults = [n for n in active_nodes if n in available_nodes]

    selected_nodes = st.sidebar.multiselect(
        "选择节点",
        available_nodes,
        default=valid_defaults
    )

    if st.sidebar.button("💾 保存配置"):
        set_active_nodes(selected_nodes)
        st.sidebar.success("配置已保存")
        time.sleep(0.5)
        st.rerun()

# =========================================================
# 时间过滤
# =========================================================

time_options = {
    "过去1分钟": timedelta(minutes=1),
    "过去5分钟": timedelta(minutes=5),
    "过去10分钟": timedelta(minutes=10),
    "过去30分钟": timedelta(minutes=30),
    "过去1小时": timedelta(hours=1),
    "过去12小时": timedelta(hours=12),
    "过去1天": timedelta(days=1),
    "过去7天": timedelta(days=7),
}

selected_time_label = st.radio(
    "⏳ 时间范围",
    options=list(time_options.keys()),
    index=2,
    horizontal=True
)

time_delta = time_options[selected_time_label]
start_time = datetime.now() - time_delta

# =========================================================
# SQL层过滤
# =========================================================

conn = get_db_connection()
try:
    query = """
    SELECT timestamp, node, delay, success, loss
    FROM logs
    WHERE timestamp >= ?
    ORDER BY timestamp ASC
    """
    df = pd.read_sql_query(
        query,
        conn,
        params=[start_time.strftime("%Y-%m-%d %H:%M:%S")]
    )
finally:
    conn.close()

# =========================================================
# 数据分析
# =========================================================

st.subheader("📊 节点分析")

if df.empty:
    st.info("当前时间范围暂无数据，请稍等或选择更长的时间范围。")
else:
    df['timestamp'] = pd.to_datetime(df['timestamp'])

    # =====================================================
    # 统计表
    # =====================================================
    stats = []
    for node in df['node'].unique():
        node_df = df[df['node'] == node]
        total = len(node_df)
        losses = node_df['loss'].sum()
        success_df = node_df[node_df['success'] == 1]
        
        avg_ping = success_df['delay'].mean()
        jitter = success_df['delay'].std()
        loss_rate = (losses / total * 100) if total > 0 else 0

        stats.append({
            "节点": node,
            "测试次数": total,
            "丢包率": f"{loss_rate:.2f}%",
            "平均延迟": f"{avg_ping:.0f} ms" if pd.notna(avg_ping) else "N/A",
            "抖动": f"{jitter:.1f}" if pd.notna(jitter) else "N/A"
        })

    stats_df = pd.DataFrame(stats)
    st.dataframe(stats_df, use_container_width=True)

    # =====================================================
    # 图表渲染
    # =====================================================
    df_plot = df.copy()
    # 将无效延迟设为 None 以便 Plotly 断开连线（代表丢包）
    df_plot['delay'] = df_plot['delay'].apply(
        lambda x: x if pd.notna(x) and x > 0 else None
    )

    show_markers = len(df_plot) < 1000

    fig = px.line(
        df_plot,
        x='timestamp',
        y='delay',
        color='node',
        markers=show_markers,
        title=f"节点延迟趋势 - {selected_time_label}"
    )

    fig.update_layout(
        xaxis_title="时间",
        yaxis_title="延迟 (ms)",
        hovermode="x unified",
        height=600
    )

    # 【体验优化】：如果时间范围大于1天，X轴加上日期，否则只显示时间
    if time_delta >= timedelta(days=1):
        fig.update_xaxes(tickformat="%m-%d %H:%M")
    else:
        fig.update_xaxes(tickformat="%H:%M:%S")

    st.plotly_chart(fig, use_container_width=True)

    # =====================================================
    # 导出
    # =====================================================
    csv = df.to_csv(index=False).encode('utf-8-sig')
    st.download_button(
        label="📥 导出当前数据 (CSV)",
        data=csv,
        file_name=f'clash_logs_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv',
        mime='text/csv'
    )
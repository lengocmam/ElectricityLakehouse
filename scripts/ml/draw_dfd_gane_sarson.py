import os
import shutil
import xml.etree.ElementTree as ET
from xml.dom import minidom
import matplotlib.pyplot as plt
import matplotlib.patches as patches
from matplotlib.patches import FancyArrowPatch

OUT_DIR = "data_exports/ml_results"
ART_DIR = os.path.join("data_exports", "ml_results")
DPI = 300
os.makedirs(OUT_DIR, exist_ok=True)
plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial"]


def gs_entity(ax, cx, cy, w, h, title, body="", lw=1.8, title_fs=9.3, body_fs=7.9):
    ax.add_patch(
        patches.Rectangle(
            (cx - w / 2, cy - h / 2), w, h,
            facecolor="white", edgecolor="black", linewidth=lw, zorder=3
        )
    )
    if body:
        ax.text(cx, cy + h * 0.22, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, cy - h * 0.18, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.25, zorder=4)
    else:
        ax.text(cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def gs_process(ax, cx, cy, w, h, pid, title, body="", lw=1.8, pid_fs=8.8, title_fs=9.2, body_fs=7.8):
    r_pad = 0.22
    box = patches.FancyBboxPatch(
        (cx - w / 2 + r_pad, cy - h / 2 + r_pad),
        w - 2 * r_pad, h - 2 * r_pad,
        boxstyle=f"round,pad={r_pad},rounding_size=0.32",
        facecolor="white", edgecolor="black", linewidth=lw, zorder=3
    )
    ax.add_patch(box)

    header_h = min(0.50, h * 0.22)
    y_div = cy + h / 2 - header_h
    ax.plot([cx - w / 2, cx + w / 2], [y_div, y_div], color="black", linewidth=lw * 0.85, zorder=4)
    ax.text(cx, cy + h / 2 - header_h / 2, pid, fontsize=pid_fs, fontweight="bold",
            ha="center", va="center", color="black", zorder=4)

    body_cy = (cy - h / 2 + y_div) / 2
    body_h = y_div - (cy - h / 2)
    if body:
        ax.text(cx, body_cy + body_h * 0.24, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", linespacing=1.18, zorder=4)
        ax.text(cx, body_cy - body_h * 0.21, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.22, zorder=4)
    else:
        ax.text(cx, body_cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", linespacing=1.2, zorder=4)


def gs_store(ax, cx, cy, w, h, sid, title, body="", lw=1.8, sid_fs=9.0, title_fs=9.0, body_fs=7.7):
    x_l, x_r = cx - w / 2, cx + w / 2
    y_b, y_t = cy - h / 2, cy + h / 2
    id_w = min(0.75, w * 0.22)

    ax.add_patch(patches.Rectangle((x_l, y_b), w, h, facecolor="white", edgecolor="none", zorder=2))
    ax.plot([x_r, x_l, x_l, x_r], [y_t, y_t, y_b, y_b], color="black", linewidth=lw, zorder=3)
    ax.plot([x_l + id_w, x_l + id_w], [y_b, y_t], color="black", linewidth=lw * 0.85, zorder=3)

    ax.text(x_l + id_w / 2, cy, sid, fontsize=sid_fs, fontweight="bold",
            ha="center", va="center", color="black", zorder=4)

    text_cx = x_l + id_w + (w - id_w) / 2
    if body:
        ax.text(text_cx, cy + h * 0.20, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(text_cx, cy - h * 0.18, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.22, zorder=4)
    else:
        ax.text(text_cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def gs_flow(ax, x1, y1, x2, y2, label="", lx=None, ly=None, lw=1.55):
    arr = FancyArrowPatch((x1, y1), (x2, y2),
                          arrowstyle="-|>", mutation_scale=15,
                          linewidth=lw, color="black", zorder=2)
    ax.add_patch(arr)
    if label:
        tx = lx if lx is not None else (x1 + x2) / 2
        ty = ly if ly is not None else (y1 + y2) / 2
        ax.text(tx, ty, label, fontsize=7.8, style="italic", ha="center", va="center",
                color="black", bbox=dict(boxstyle="square,pad=0.12", facecolor="white", edgecolor="none"), zorder=5)


def gs_legend(ax, x0, y0, w, h=1.05):
    ax.add_patch(patches.Rectangle((x0, y0), w, h, facecolor="white", edgecolor="black",
                                   linewidth=1.1, linestyle="--", zorder=1))
    cy = y0 + h / 2
    ax.text(x0 + 0.85, cy, "CHÚ GIẢI:", fontsize=8.8, fontweight="bold", ha="center", va="center")

    ex = x0 + 1.9
    ax.add_patch(patches.Rectangle((ex, cy - 0.27), 0.72, 0.54, fc="white", ec="black", lw=1.4))
    ax.text(ex + 0.85, cy, "Thực thể ngoài\n(External Entity)", fontsize=7.8, ha="left", va="center")

    px = x0 + w * 0.30
    ax.add_patch(patches.FancyBboxPatch((px, cy - 0.25), 0.68, 0.50,
                                        boxstyle="round,pad=0.06,rounding_size=0.14", fc="white", ec="black", lw=1.4))
    ax.plot([px - 0.06, px + 0.74], [cy + 0.13, cy + 0.13], color="black", lw=1.1)
    ax.text(px + 0.88, cy, "Tiến trình xử lý\n(Process)", fontsize=7.8, ha="left", va="center")

    sx = x0 + w * 0.56
    ax.plot([sx + 0.90, sx, sx, sx + 0.90], [cy + 0.26, cy + 0.26, cy - 0.26, cy - 0.26], color="black", lw=1.4)
    ax.plot([sx + 0.26, sx + 0.26], [cy - 0.26, cy + 0.26], color="black", lw=1.1)
    ax.text(sx + 0.13, cy, "D", fontsize=7.2, fontweight="bold", ha="center", va="center")
    ax.text(sx + 1.05, cy, "Kho lưu trữ\n(Data Store)", fontsize=7.8, ha="left", va="center")

    fx = x0 + w * 0.80
    ax.add_patch(FancyArrowPatch((fx, cy), (fx + 0.95, cy), arrowstyle="-|>", mutation_scale=13, lw=1.5, color="black"))
    ax.text(fx + 1.08, cy, "Luồng dữ liệu\n(Data Flow)", fontsize=7.8, ha="left", va="center")


def render_gs_overall():
    fig, ax = plt.subplots(figsize=(14.0, 18.8), dpi=DPI)
    ax.set_xlim(0, 17.0)
    ax.set_ylim(-1.6, 20.6)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(8.5, 20.1, "SƠ ĐỒ LUỒNG DỮ LIỆU (DFD MỨC 1) — TẦNG HỌC MÁY",
            fontsize=14.0, fontweight="bold", ha="center", va="center")
    ax.text(8.5, 19.55, "Ký pháp chuẩn Gane & Sarson — Dự báo Phụ tải Ngắn hạn (H = 1h) & Conformal Prediction",
            fontsize=9.8, style="italic", ha="center", va="center", color="#222222")
    gs_legend(ax, 0.5, 18.0, 16.0, 1.1)

    y1 = 15.7
    gs_entity(ax, 2.3, y1, 3.4, 1.65, "Hệ thống Điều phối", "Airflow DAG /\nKỹ sư Học máy")
    gs_process(ax, 8.5, y1, 4.1, 2.25, "1.0", "Lọc & Tạo đặc trưng",
               "• Loại 12 nguồn phát (chống rò rỉ)\n• Lọc cộng tuyến |r| > 0,95 & PACF\n• Tạo 24 trễ & 6 biến trượt")
    gs_store(ax, 14.5, y1, 3.8, 1.65, "D1", "Iceberg Gold (Nguồn)",
             "fact_load, fact_weather,\nfact_gen, dim_time")

    gs_flow(ax, 4.0, y1, 6.45, y1, "Lệnh chạy &\nQuy tắc lọc", ly=y1 + 0.42)
    gs_flow(ax, 12.6, y1, 10.55, y1, "Chuỗi thô\n(25.199h, 34 biến)", ly=y1 + 0.42)

    y2 = 12.1
    gs_store(ax, 2.3, y2, 3.6, 1.65, "D3", "Kho tham số Scaler",
             "StandardScaler đóng băng\n(Chỉ Fit trên Final Train)")
    gs_process(ax, 8.5, y2, 4.3, 2.35, "2.0", "Phân hoạch & Chuẩn hóa",
               "• 5 đoạn: Train (20.063h) | Gap 7d\n  Calib (1.464h) | Gap 7d | Test (3.336h)\n• Biến đổi Bảng 2D & Tensor 3D")
    gs_store(ax, 14.5, y2, 3.8, 1.65, "D2", "Feature Store",
             "hourly_feature_store.csv\n(16 chuẩn & 43 mở rộng)")

    ax.plot([10.55, 14.5], [14.1, 14.1], color="black", lw=1.55, zorder=2)
    ax.plot([10.55, 10.55], [y1 - 0.55, 14.1], color="black", lw=1.55, zorder=2)
    gs_flow(ax, 14.5, 14.1, 14.5, y2 + 0.825, "Bảng 16 & 43 biến", lx=12.6, ly=14.35)
    gs_flow(ax, 12.6, y2, 10.65, y2, "Tập đặc trưng\nđa biến", ly=y2 + 0.42)
    gs_flow(ax, 6.35, y2, 4.1, y2, "Tham số chuẩn hóa\n(Mean, Std)", ly=y2 + 0.42)

    y3 = 7.9
    x_xgb, x_s4d, x_sm = 2.8, 8.5, 14.2
    gs_process(ax, x_xgb, y3, 4.1, 2.35, "3.1", "Huấn luyện XGBoost",
               "• 500 cây, max_depth = 6\n• lr = 0,03, sub/col = 0,8\n• Dừng sớm 30, 5 Seeds")
    gs_process(ax, x_s4d, y3, 4.2, 2.35, "3.2", "Huấn luyện S4D (LTI)",
               "• Linear Proj (43 → 32)\n• 2 tầng HiPPO, FFT\n• Smooth L1, 5 Seeds")
    gs_process(ax, x_sm, y3, 4.2, 2.35, "3.3", "Huấn luyện S-Mamba",
               "• Linear Proj (14 → 32)\n• 2 block chọn lọc 2 chiều\n• Smooth L1, 5 Seeds")

    y_bus1 = 10.25
    ax.plot([8.5, 8.5], [y2 - 1.175, y_bus1], color="black", lw=1.55, zorder=2)
    ax.plot([x_xgb, x_sm], [y_bus1, y_bus1], color="black", lw=1.55, zorder=2)
    gs_flow(ax, x_xgb, y_bus1, x_xgb, y3 + 1.175, "Bảng phẳng 2D\n[N × 16 cột]", lx=x_xgb, ly=9.65)
    gs_flow(ax, x_s4d, y_bus1, x_s4d, y3 + 1.175, "Tensor 3D Mở rộng\n[N × 24h × 43 kênh]", lx=x_s4d, ly=9.65)
    gs_flow(ax, x_sm, y_bus1, x_sm, y3 + 1.175, "Tensor 3D Chuẩn\n[N × 24h × 14 kênh]", lx=x_sm, ly=9.65)

    y4 = 3.65
    x_p4, x_p5 = 5.2, 13.0
    gs_process(ax, x_p4, y4, 4.5, 2.30, "4.0", "Đối chuẩn & Kiểm định",
               "• Tính MAE, RMSE, WAPE, R²\n• Diebold-Mariano (HAC h=24)\n• Block Bootstrap 95% (1.000 lần)")
    gs_process(ax, x_p5, y4, 4.5, 2.30, "5.0", "Hiệu chuẩn Conformal 90%",
               "• Tính s_i = |y_i - ŷ_i| trên Calib\n• Rút phân vị q_0,90 = ±1.524,1 MW\n• Ấn định Công suất Dự phòng quay")

    y_bus2 = 5.95
    ax.plot([x_xgb, x_xgb], [y3 - 1.175, y_bus2], color="black", lw=1.55, zorder=2)
    ax.plot([x_s4d, x_s4d], [y3 - 1.175, y_bus2], color="black", lw=1.55, zorder=2)
    ax.plot([12.8, 12.8], [y3 - 1.175, y_bus2], color="black", lw=1.55, zorder=2)
    ax.plot([x_xgb, 12.8], [y_bus2, y_bus2], color="black", lw=1.55, zorder=2)
    gs_flow(ax, x_p4, y_bus2, x_p4, y4 + 1.15, "Chuỗi dự báo ŷ_t\n(XGBoost, S4D, S-Mamba × 5 Seeds)", lx=x_p4, ly=5.38)

    ax.plot([14.8, 14.8], [y3 - 1.175, 5.45], color="black", lw=1.55, zorder=2)
    ax.plot([14.8, x_p5], [5.45, 5.45], color="black", lw=1.55, zorder=2)
    gs_flow(ax, x_p5, 5.45, x_p5, y4 + 1.15, "Dự báo S-Mamba\n(Calib 1.464h & Test 3.336h)", lx=13.5, ly=5.12)

    y5 = 0.05
    gs_store(ax, 2.5, y5, 3.9, 1.65, "D4", "Kho kết quả AI",
             "unified_benchmark.json\n& ablation_16_vs_43.csv")
    gs_store(ax, 8.6, y5, 4.1, 1.65, "D5", "Iceberg Gold (Điều độ)",
             "fact_ml_day_ahead_dispatch\n(Lưu dự báo & dải tin cậy)")
    gs_entity(ax, 14.6, y5, 3.7, 1.65, "Điều độ viên (NSMO)",
              "Metabase Dashboard 05\n(Giám sát & Lập lịch 24h)")

    ax.plot([x_p4, x_p4], [y4 - 1.15, 1.70], color="black", lw=1.55, zorder=2)
    ax.plot([x_p4, 2.5], [1.70, 1.70], color="black", lw=1.55, zorder=2)
    gs_flow(ax, 2.5, 1.70, 2.5, y5 + 0.825, "Bảng chỉ số 5 Seeds\n& Kết quả kiểm định", lx=3.85, ly=2.02)

    ax.plot([x_p5, x_p5], [y4 - 1.15, 1.70], color="black", lw=1.55, zorder=2)
    ax.plot([8.6, 14.6], [1.70, 1.70], color="black", lw=1.55, zorder=2)
    gs_flow(ax, 8.6, 1.70, 8.6, y5 + 0.825, "Dự báo ŷ_t &\nDải [ŷ_t ± q]", lx=10.1, ly=2.02)
    gs_flow(ax, 14.6, 1.70, 14.6, y5 + 0.825, "Lịch phụ tải 24h &\nDự phòng quay", lx=14.6, ly=2.02)

    plt.tight_layout(pad=0.25)
    p = os.path.join(OUT_DIR, "dfd_gs_ml_overall.png")
    plt.savefig(p, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] {p}")


def render_gs_model_level2(filename, title, subtitle, cfg):
    fig, ax = plt.subplots(figsize=(15.8, 9.8), dpi=DPI)
    ax.set_xlim(0, 19.6)
    ax.set_ylim(0, 11.8)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(9.8, 11.35, title, fontsize=13.5, fontweight="bold", ha="center", va="center")
    ax.text(9.8, 10.82, subtitle, fontsize=9.8, style="italic", ha="center", va="center", color="#222222")
    gs_legend(ax, 1.3, 9.45, 17.0, 1.02)

    gs_store(ax, 2.35, 7.80, 3.7, 1.48, "D2", "Feature Store", cfg["d2_body"])
    gs_store(ax, 2.35, 5.50, 3.7, 1.48, "D3", "Kho tham số Scaler", "StandardScaler đóng băng\n(Chỉ Fit trên Final Train)")
    gs_entity(ax, 2.35, 2.05, 3.7, 1.55, "Hệ thống Điều phối", "Airflow / Kỹ sư ML\n(Cấu hình & 5 Seeds)")

    gs_process(ax, 9.0, 6.65, 4.3, 2.45, cfg["p1_id"], cfg["p1_title"], cfg["p1_body"])
    gs_process(ax, 16.5, 6.65, 4.5, 2.45, cfg["p2_id"], cfg["p2_title"], cfg["p2_body"])

    gs_process(ax, 16.5, 2.15, 4.5, 2.40, cfg["p3_id"], cfg["p3_title"], cfg["p3_body"])

    if cfg["dest_type"] == "store_and_entity":
        gs_store(ax, 9.0, 3.15, 4.3, 1.45, cfg["dest_sid"], cfg["dest_title"], cfg["dest_body"])
        gs_entity(ax, 9.0, 1.15, 4.3, 1.45, cfg["ent_title"], cfg["ent_body"])
    else:
        gs_store(ax, 9.0, 3.15, 4.3, 1.45, cfg["model_sid"], cfg["model_title"], cfg["model_body"])
        gs_store(ax, 9.0, 1.15, 4.3, 1.45, cfg["dest_sid"], cfg["dest_title"], cfg["dest_body"])

    ax.plot([4.20, 5.60], [7.80, 7.80], color="black", lw=1.55, zorder=2)
    ax.plot([5.60, 5.60], [7.80, 7.15], color="black", lw=1.55, zorder=2)
    gs_flow(ax, 5.60, 7.15, 6.85, 7.15, cfg["f_d2_p1"], lx=5.55, ly=8.12)

    ax.plot([4.20, 5.60], [5.50, 5.50], color="black", lw=1.55, zorder=2)
    ax.plot([5.60, 5.60], [5.50, 6.15], color="black", lw=1.55, zorder=2)
    gs_flow(ax, 5.60, 6.15, 6.85, 6.15, "Tham số Scaler", lx=5.55, ly=5.15)

    ax.plot([2.35, 2.35], [2.825, 4.35], color="black", lw=1.50, zorder=2)
    ax.plot([2.35, 7.85], [4.35, 4.35], color="black", lw=1.50, zorder=2)
    gs_flow(ax, 7.85, 4.35, 7.85, 5.425, "Siêu tham số & 5 Seeds", lx=4.95, ly=4.62)

    gs_flow(ax, 11.15, 6.65, 14.25, 6.65, cfg["f_p1_p2"], lx=12.70, ly=7.15)

    gs_flow(ax, 16.5, 5.425, 16.5, 3.35, cfg["f_p2_p3"], lx=16.5, ly=4.42)

    if cfg["dest_type"] == "store_and_entity":
        ax.plot([14.25, 12.85], [2.15, 2.15], color="black", lw=1.55, zorder=2)
        ax.plot([12.85, 12.85], [1.15, 3.15], color="black", lw=1.55, zorder=2)
        gs_flow(ax, 12.85, 3.15, 11.15, 3.15, cfg["f_p3_dest"], lx=12.00, ly=3.52)
        gs_flow(ax, 12.85, 1.15, 11.15, 1.15, cfg["f_p3_ent"], lx=12.00, ly=0.78)
    else:
        ax.plot([14.95, 14.95], [5.425, 4.45], color="black", lw=1.50, zorder=2)
        ax.plot([14.95, 12.40], [4.45, 4.45], color="black", lw=1.50, zorder=2)
        ax.plot([12.40, 12.40], [4.45, 3.15], color="black", lw=1.50, zorder=2)
        gs_flow(ax, 12.40, 3.15, 11.15, 3.15, "Trọng số 5 Seeds", lx=13.45, ly=4.75)

        ax.plot([14.25, 12.85], [2.15, 2.15], color="black", lw=1.55, zorder=2)
        ax.plot([12.85, 12.85], [2.15, 1.15], color="black", lw=1.55, zorder=2)
        gs_flow(ax, 12.85, 1.15, 11.15, 1.15, cfg["f_p3_dest"], lx=12.50, ly=0.75)

    plt.tight_layout(pad=0.25)
    p = os.path.join(OUT_DIR, filename)
    plt.savefig(p, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] {p}")


def build_gane_sarson_drawio():
    ST_ENT  = "rounded=0;whiteSpace=wrap;html=1;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.8;fontFamily=Arial;fontSize=11;fontColor=#000000;spacing=6;"
    ST_PROC = "rounded=1;arcSize=14;whiteSpace=wrap;html=1;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.8;fontFamily=Arial;fontSize=11;fontColor=#000000;verticalAlign=top;spacingTop=4;spacingLeft=6;spacingRight=6;"
    ST_STR  = "shape=partialRectangle;whiteSpace=wrap;html=1;top=1;bottom=1;left=1;right=0;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.8;fontFamily=Arial;fontSize=11;fontColor=#000000;spacing=6;"
    ST_EDGE = "edgeStyle=orthogonalEdgeStyle;rounded=0;orthogonalLoop=1;jettySize=auto;html=1;strokeColor=#000000;strokeWidth=1.5;endArrow=block;endFill=1;fontFamily=Arial;fontSize=10;fontStyle=2;labelBackgroundColor=#FFFFFF;fontColor=#000000;"
    ST_TXT  = "text;html=1;strokeColor=none;fillColor=none;align=center;verticalAlign=middle;whiteSpace=wrap;rounded=0;fontFamily=Arial;fontColor=#000000;"
    ST_LEG  = "rounded=0;whiteSpace=wrap;html=1;fillColor=none;strokeColor=#000000;strokeWidth=1;dashed=1;"

    def add_v(root, cid, val, st, x, y, w, h):
        c = ET.SubElement(root, "mxCell", id=cid, value=val, style=st, vertex="1", parent="1")
        ET.SubElement(c, "mxGeometry", x=str(x), y=str(y), width=str(w), height=str(h), **{"as": "geometry"})

    def add_e(root, cid, s, t, lbl="", ex=None, ey=None, enx=None, eny=None):
        st = ST_EDGE
        if ex is not None: st += f"exitX={ex};exitY={ey};exitDx=0;exitDy=0;"
        if enx is not None: st += f"entryX={enx};entryY={eny};entryDx=0;entryDy=0;"
        c = ET.SubElement(root, "mxCell", id=cid, value=lbl, style=st, edge="1", parent="1", source=s, target=t)
        ET.SubElement(c, "mxGeometry", relative="1", **{"as": "geometry"})

    def add_proc(root, cid, pid, title, body, x, y, w, h):
        val = f"<b>{pid}</b><hr size='1' color='#000000'/><b>{title}</b><br/><br/>{body}"
        add_v(root, cid, val, ST_PROC, x, y, w, h)

    def add_store(root, cid, sid, title, body, x, y, w, h):
        val = f"<b>[{sid}] {title}</b><br/><br/>{body}"
        add_v(root, cid, val, ST_STR, x, y, w, h)

    def add_leg(root, x0, y0, w, pfx):
        add_v(root, f"{pfx}_lb", "", ST_LEG, x0, y0, w, 62)
        add_v(root, f"{pfx}_lt", "<b>CHÚ GIẢI:</b>", ST_TXT + "fontSize=11;align=left;", x0 + 15, y0 + 16, 80, 30)
        add_v(root, f"{pfx}_le", "", "rounded=0;whiteSpace=wrap;html=1;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.4;", x0 + 105, y0 + 16, 46, 30)
        add_v(root, f"{pfx}_let", "Thực thể ngoài<br/>(External Entity)", ST_TXT + "fontSize=10;align=left;", x0 + 158, y0 + 14, 120, 34)
        add_v(root, f"{pfx}_lp", "<b>1.0</b><hr size='1'/>", "rounded=1;arcSize=18;whiteSpace=wrap;html=1;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.4;fontSize=8;verticalAlign=top;", x0 + int(w * 0.30), y0 + 13, 46, 36)
        add_v(root, f"{pfx}_lpt", "Tiến trình xử lý<br/>(Process)", ST_TXT + "fontSize=10;align=left;", x0 + int(w * 0.30) + 54, y0 + 14, 120, 34)
        add_v(root, f"{pfx}_ls", "<b>D1</b>", "shape=partialRectangle;whiteSpace=wrap;html=1;top=1;bottom=1;left=1;right=0;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.4;fontSize=9;", x0 + int(w * 0.56), y0 + 16, 52, 30)
        add_v(root, f"{pfx}_lst", "Kho lưu trữ<br/>(Data Store)", ST_TXT + "fontSize=10;align=left;", x0 + int(w * 0.56) + 60, y0 + 14, 110, 34)
        add_v(root, f"{pfx}_lf", "───►  Luồng dữ liệu (Data Flow)", ST_TXT + "fontSize=10;align=left;", x0 + int(w * 0.77), y0 + 16, 210, 30)

    def new_page(mxfile, pid, name, pw, ph):
        d = ET.SubElement(mxfile, "diagram", id=pid, name=name)
        m = ET.SubElement(d, "mxGraphModel", dx="1422", dy="794", grid="1", gridSize="10",
                          guides="1", tooltips="1", connect="1", arrows="1", fold="1",
                          page="1", pageScale="1", pageWidth=str(pw), pageHeight=str(ph), math="0", shadow="0")
        r = ET.SubElement(m, "root")
        ET.SubElement(r, "mxCell", id="0")
        ET.SubElement(r, "mxCell", id="1", parent="0")
        return r

    mxfile = ET.Element("mxfile", host="app.diagrams.net", version="24.7.17")

    r1 = new_page(mxfile, "gs-m1", "1. DFD Mức 1 - Tổng thể ML", 1169, 1540)
    add_v(r1, "t1", "<b>SƠ ĐỒ LUỒNG DỮ LIỆU (DFD MỨC 1) — TẦNG HỌC MÁY (GANE & SARSON)</b>", ST_TXT + "fontSize=15;", 60, 20, 1050, 30)
    add_v(r1, "s1", "<i>Dự báo Phụ tải Hệ thống Điện Ngắn hạn (H = 1h) & Conformal Prediction</i>", ST_TXT + "fontSize=12;", 60, 50, 1050, 24)
    add_leg(r1, 60, 85, 1050, "g1")

    add_v(r1, "e1", "<b>Hệ thống Điều phối</b><br/><br/>Airflow DAG /<br/>Kỹ sư Học máy", ST_ENT, 60, 200, 220, 110)
    add_proc(r1, "p1", "1.0", "Lọc & Tạo đặc trưng", "• Loại 12 nguồn phát<br/>• Lọc |r| > 0,95 & PACF<br/>• Tạo 24 trễ & 6 biến trượt", 420, 175, 290, 160)
    add_store(r1, "d1", "D1", "Iceberg Gold (Nguồn)", "fact_load, fact_weather,<br/>fact_gen, dim_time", 860, 200, 250, 110)
    add_e(r1, "f1", "e1", "p1", "Lệnh chạy & Quy tắc lọc", 1, 0.5, 0, 0.5)
    add_e(r1, "f2", "d1", "p1", "Chuỗi thô (25.199h, 34 biến)", 0, 0.5, 1, 0.5)

    add_store(r1, "d3", "D3", "Kho tham số Scaler", "StandardScaler đóng băng<br/>(Chỉ Fit trên Final Train)", 60, 445, 230, 110)
    add_proc(r1, "p2", "2.0", "Phân hoạch & Chuẩn hóa", "• 5 đoạn: Train (20.063h) | Gap 7d<br/>Calib (1.464h) | Gap 7d | Test (3.336h)<br/>• Biến đổi Bảng 2D & Tensor 3D", 415, 420, 300, 160)
    add_store(r1, "d2", "D2", "Feature Store", "hourly_feature_store.csv<br/>(16 chuẩn & 43 mở rộng)", 860, 445, 250, 110)
    add_e(r1, "f3", "p1", "d2", "Bảng 16 & 43 biến", 1, 0.85, 0.5, 0)
    add_e(r1, "f4", "d2", "p2", "Tập đặc trưng đa biến", 0, 0.5, 1, 0.5)
    add_e(r1, "f5", "p2", "d3", "Tham số chuẩn hóa", 0, 0.5, 1, 0.5)

    add_proc(r1, "p31", "3.1", "Huấn luyện XGBoost", "• 500 cây, max_depth = 6<br/>• lr = 0,03, sub/col = 0,8<br/>• Dừng sớm 30, 5 Seeds", 60, 710, 280, 155)
    add_proc(r1, "p32", "3.2", "Huấn luyện S4D (LTI)", "• Linear Proj (43 → 32)<br/>• 2 tầng HiPPO, FFT<br/>• Smooth L1, 5 Seeds", 425, 710, 280, 155)
    add_proc(r1, "p33", "3.3", "Huấn luyện S-Mamba", "• Linear Proj (14 → 32)<br/>• 2 block chọn lọc 2 chiều<br/>• Smooth L1, 5 Seeds", 790, 710, 280, 155)
    add_e(r1, "f6a", "p2", "p31", "Bảng phẳng 2D [N×16]", 0.5, 1, 0.5, 0)
    add_e(r1, "f6b", "p2", "p32", "Tensor 3D [N×24h×43]", 0.5, 1, 0.5, 0)
    add_e(r1, "f6c", "p2", "p33", "Tensor 3D [N×24h×14]", 0.5, 1, 0.5, 0)

    add_proc(r1, "p4", "4.0", "Đối chuẩn & Kiểm định", "• Tính MAE, RMSE, WAPE, R²<br/>• Diebold-Mariano (HAC h=24)<br/>• Block Bootstrap 95%", 210, 1000, 300, 155)
    add_proc(r1, "p5", "5.0", "Hiệu chuẩn Conformal 90%", "• Tính s_i = |y_i - ŷ_i| trên Calib<br/>• Rút q_0,90 = ±1.524,1 MW<br/>• Ấn định Dự phòng quay", 740, 1000, 300, 155)
    add_e(r1, "f7a", "p31", "p4", "ŷ_t (XGBoost)", 0.5, 1, 0.20, 0)
    add_e(r1, "f7b", "p32", "p4", "ŷ_t (S4D)", 0.5, 1, 0.55, 0)
    add_e(r1, "f7c", "p33", "p4", "ŷ_t (S-Mamba)", 0.20, 1, 0.85, 0)
    add_e(r1, "f7d", "p33", "p5", "S-Mamba (Calib & Test)", 0.70, 1, 0.5, 0)

    add_store(r1, "d4", "D4", "Kho kết quả AI", "unified_benchmark.json<br/>& ablation_16_vs_43.csv", 60, 1290, 260, 110)
    add_store(r1, "d5", "D5", "Iceberg Gold (Điều độ)", "fact_ml_day_ahead_dispatch<br/>(Dự báo & dải tin cậy)", 455, 1290, 270, 110)
    add_v(r1, "e2", "<b>Điều độ viên (NSMO)</b><br/><br/>Metabase Dashboard 05<br/>(Giám sát & Lập lịch 24h)", ST_ENT, 845, 1290, 260, 110)
    add_e(r1, "f8", "p4", "d4", "Chỉ số 5 Seeds & Kiểm định", 0.5, 1, 0.5, 0)
    add_e(r1, "f9a", "p5", "d5", "Dự báo ŷ_t & Dải [ŷ_t ± q]", 0.25, 1, 0.5, 0)
    add_e(r1, "f9b", "p5", "e2", "Lịch phụ tải 24h & Dự phòng quay", 0.75, 1, 0.5, 0)

    def add_l2_page(pid, tab, title, sub, cfg):
        r = new_page(mxfile, pid, tab, 1360, 820)
        add_v(r, f"{pid}_t", f"<b>{title}</b>", ST_TXT + "fontSize=15;", 80, 20, 1200, 30)
        add_v(r, f"{pid}_s", f"<i>{sub}</i>", ST_TXT + "fontSize=12;", 80, 50, 1200, 24)
        add_leg(r, 130, 85, 1100, pid)

        add_store(r, f"{pid}_d2", "D2", "Feature Store", cfg["d2_body"].replace("\n", "<br/>"), 40, 185, 250, 100)
        add_store(r, f"{pid}_d3", "D3", "Kho tham số Scaler", "StandardScaler đóng băng<br/>(Chỉ Fit trên Final Train)", 40, 345, 250, 100)
        add_v(r, f"{pid}_e1", "<b>Hệ thống Điều phối</b><br/><br/>Airflow / Kỹ sư ML<br/>(Cấu hình & 5 Seeds)", ST_ENT, 40, 585, 250, 105)

        add_proc(r, f"{pid}_p1", cfg["p1_id"], cfg["p1_title"], cfg["p1_body"].replace("\n", "<br/>"), 460, 230, 295, 175)
        add_proc(r, f"{pid}_p2", cfg["p2_id"], cfg["p2_title"], cfg["p2_body"].replace("\n", "<br/>"), 990, 230, 310, 175)
        add_proc(r, f"{pid}_p3", cfg["p3_id"], cfg["p3_title"], cfg["p3_body"].replace("\n", "<br/>"), 990, 550, 310, 170)

        if cfg["dest_type"] == "store_and_entity":
            add_store(r, f"{pid}_dest1", cfg["dest_sid"], cfg["dest_title"], cfg["dest_body"].replace("\n", "<br/>"), 460, 510, 295, 100)
            add_v(r, f"{pid}_dest2", f"<b>{cfg['ent_title']}</b><br/><br/>{cfg['ent_body'].replace(chr(10), '<br/>')}", ST_ENT, 460, 650, 295, 100)
            add_e(r, f"{pid}_ef1", f"{pid}_p3", f"{pid}_dest1", cfg["f_p3_dest"], 0, 0.30, 1, 0.5)
            add_e(r, f"{pid}_ef2", f"{pid}_p3", f"{pid}_dest2", cfg["f_p3_ent"], 0, 0.72, 1, 0.5)
        else:
            add_store(r, f"{pid}_dest1", cfg["model_sid"], cfg["model_title"], cfg["model_body"].replace("\n", "<br/>"), 460, 510, 295, 100)
            add_store(r, f"{pid}_dest2", cfg["dest_sid"], cfg["dest_title"], cfg["dest_body"].replace("\n", "<br/>"), 460, 650, 295, 100)
            add_e(r, f"{pid}_ef1", f"{pid}_p2", f"{pid}_dest1", "Trọng số 5 Seeds", 0.25, 1, 1, 0.5)
            add_e(r, f"{pid}_ef2", f"{pid}_p3", f"{pid}_dest2", cfg["f_p3_dest"], 0, 0.72, 1, 0.5)

        add_e(r, f"{pid}_ea", f"{pid}_d2", f"{pid}_p1", cfg["f_d2_p1"], 1, 0.5, 0, 0.28)
        add_e(r, f"{pid}_eb", f"{pid}_d3", f"{pid}_p1", "Tham số Scaler", 1, 0.5, 0, 0.72)
        add_e(r, f"{pid}_ec", f"{pid}_e1", f"{pid}_p1", "Siêu tham số & 5 Seeds", 0.5, 0, 0.25, 1)
        add_e(r, f"{pid}_ed", f"{pid}_p1", f"{pid}_p2", cfg["f_p1_p2"].replace("\n", " "), 1, 0.5, 0, 0.5)
        add_e(r, f"{pid}_ee", f"{pid}_p2", f"{pid}_p3", cfg["f_p2_p3"].replace("\n", " "), 0.65, 1, 0.65, 0)

    for pid, tab, title, sub, cfg in MODEL_CONFIGS:
        add_l2_page(pid, tab, title, sub, cfg)

    raw_xml = ET.tostring(mxfile, encoding="utf-8")
    pretty_xml = minidom.parseString(raw_xml).toprettyxml(indent="  ", encoding="utf-8")
    out_dio = os.path.join(OUT_DIR, "dfd_gane_sarson_4_so_do.drawio")
    with open(out_dio, "wb") as f:
        f.write(pretty_xml)
    print(f"[OK] {out_dio}")


MODEL_CONFIGS = [
    (
        "gs-xgb", "2. DFD Mức 2 - XGBoost",
        "SƠ ĐỒ LUỒNG DỮ LIỆU (DFD MỨC 2) — PHÂN RÃ TIẾN TRÌNH 3.1 (XGBOOST)",
        "Ký pháp Gane & Sarson — Mô hình Cây quyết định Bảng phẳng 2D (16 biến chuẩn)",
        {
            "file": "dfd_gs_xgboost.png",
            "d2_body": "hourly_feature_store.csv\n(13 ngoại sinh + 3 trễ)",
            "p1_id": "3.1.1", "p1_title": "Trích xuất Bảng 2D & Chia 90/10",
            "p1_body": "• Lọc 16 biến chuẩn\n• Chuẩn hóa bằng Scaler\n• Cắt 10% đuôi Train làm\n  Validation dừng sớm",
            "p2_id": "3.1.2", "p2_title": "Huấn luyện Rừng cây XGBoost",
            "p2_body": "• n_estimators=500, depth=6\n• lr=0,03, sub/col=0,8\n• early_stopping=30\n• Tối ưu Gradient/Hessian (5 Seeds)",
            "p3_id": "3.1.3", "p3_title": "Đánh giá & Phân tầng tải đỉnh",
            "p3_body": "• Tính MAE, RMSE, WAPE, R²\n• Đo độ lệch hệ thống (Bias âm)\n• Kiểm tra ngoại suy tại\n  đỉnh > 55.415 MW",
            "f_d2_p1": "16 biến chuẩn",
            "f_p1_p2": "Ma trận 2D [N × 16]\n(Train/Val/Calib/Test)",
            "f_p2_p3": "Chuỗi dự báo ŷ_t (MW)\n5 Seeds (Calib & Test)",
            "dest_type": "two_stores",
            "model_sid": "D6", "model_title": "Kho mô hình XGBoost", "model_body": "5 bộ cây quyết định\n(Seeds 42,101,2024,777,999)",
            "dest_sid": "D4", "dest_title": "Kho kết quả AI", "dest_body": "unified_benchmark.json\n& Bảng đối chuẩn 3.3",
            "f_p3_dest": "Chỉ số 5 Seeds & Phần dư"
        }
    ),
    (
        "gs-s4d", "3. DFD Mức 2 - S4D",
        "SƠ ĐỒ LUỒNG DỮ LIỆU (DFD MỨC 2) — PHÂN RÃ TIẾN TRÌNH 3.2 (S4D)",
        "Ký pháp Gane & Sarson — Không gian Trạng thái Tuyến tính Đường chéo (43 kênh mở rộng)",
        {
            "file": "dfd_gs_s4d.png",
            "d2_body": "hourly_feature_store.csv\n(14 gốc + 23 trễ + 6 trượt)",
            "p1_id": "3.2.1", "p1_title": "Tạo cửa sổ trượt 24h (43 kênh)",
            "p1_body": "• Chuẩn hóa độc lập 43 kênh\n• Cắt cửa sổ quá khứ L = 24h\n• Xuất Tensor Train (20.039),\n  Calib (1.464), Test (3.336)",
            "p2_id": "3.2.2", "p2_title": "Chiếu 43→32 & 2 Tầng S4D (LTI)",
            "p2_body": "• Linear Proj (43 → 32, lọc FIR)\n• d_model=32, d_state=32\n• Khởi tạo HiPPO, ZOH, FFT O(LlogL)\n• Smooth L1, 8 epochs × 5 Seeds",
            "p3_id": "3.2.3", "p3_title": "Đối chuẩn & Kiểm định Ablation",
            "p3_body": "• Tính MAE, RMSE, WAPE, R²\n• So sánh 43 kênh vs 14 kênh\n• Kiểm định Diebold-Mariano (HAC)\n• Phân tích sai số tải đỉnh",
            "f_d2_p1": "43 kênh mở rộng",
            "f_p1_p2": "Tensor 3D Mở rộng\n[N × L=24h × 43 kênh]",
            "f_p2_p3": "Chuỗi dự báo ŷ_t (MW)\nLinear Head (32 → 1)",
            "dest_type": "two_stores",
            "model_sid": "D6", "model_title": "Kho mô hình S4D", "model_body": "5 bộ trọng số PyTorch\n(Seeds 42,101,2024,777,999)",
            "dest_sid": "D4", "dest_title": "Kho kết quả AI", "dest_body": "unified_benchmark.json\n& ablation_16_vs_43.csv",
            "f_p3_dest": "Chỉ số 5 Seeds & p-value"
        }
    ),
    (
        "gs-smamba", "4. DFD Mức 2 - S-Mamba",
        "SƠ ĐỒ LUỒNG DỮ LIỆU (DFD MỨC 2) — PHÂN RÃ TIẾN TRÌNH 3.3 (S-MAMBA)",
        "Ký pháp Gane & Sarson — Không gian Trạng thái Chọn lọc 2 chiều (14 kênh) & Conformal",
        {
            "file": "dfd_gs_smamba.png",
            "d2_body": "hourly_feature_store.csv\n(Chỉ lấy 14 biến gốc)",
            "p1_id": "3.3.1", "p1_title": "Tạo cửa sổ trượt 24h (14 kênh)",
            "p1_body": "• 1 kênh Phụ tải + 13 ngoại sinh\n• KHÔNG tạo cột trễ/biến trượt\n• Cắt cửa sổ L = 24h liên tục\n  cho Train, Calib và Test",
            "p2_id": "3.3.2", "p2_title": "Chiếu 14→32 & 2 Block S-Mamba",
            "p2_body": "• Tham số B_t, C_t, Δ_t = f(x_t)\n• Quét chọn lọc 2 chiều O(L)\n• d_model=32, d_state=16\n• Smooth L1, 5 epochs × 5 Seeds",
            "p3_id": "3.3.3", "p3_title": "Hiệu chuẩn Conformal 90%",
            "p3_body": "• Tính s_i = |y_i - ŷ_i| trên Calib\n• Rút phân vị q_0,90 = ±1.524,1 MW\n• Đóng gói dải tin cậy [ŷ_t ± q]\n  ấn định Dự phòng quay",
            "f_d2_p1": "14 biến vật lý gốc",
            "f_p1_p2": "Tensor 3D Chuẩn\n[N × L=24h × 14 kênh]",
            "f_p2_p3": "Chuỗi dự báo ŷ_t (MW)\nCalib (1.464h) & Test (3.336h)",
            "dest_type": "store_and_entity",
            "dest_sid": "D5", "dest_title": "Iceberg Gold (Điều độ)", "dest_body": "fact_ml_day_ahead_dispatch\n(Nạp ngược tầng Vàng)",
            "ent_title": "Điều độ viên (NSMO)", "ent_body": "Metabase Dashboard 05\n(Lịch 24h & Dự phòng quay)",
            "f_p3_dest": "ŷ_t & Dải [ŷ_t ± q]",
            "f_p3_ent": "Hiển thị điều độ 24h"
        }
    )
]

if __name__ == "__main__":
    render_gs_overall()
    for _, _, title, sub, cfg in MODEL_CONFIGS:
        render_gs_model_level2(cfg["file"], title, sub, cfg)
    build_gane_sarson_drawio()

import os
import math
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


def draw_rect(ax, cx, cy, w, h, title, body="", lw=1.8, title_fs=9.3, body_fs=7.9):
    ax.add_patch(
        patches.Rectangle((cx - w / 2, cy - h / 2), w, h,
                          facecolor="white", edgecolor="black", linewidth=lw, zorder=3)
    )
    if body:
        ax.text(cx, cy + h * 0.27, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, cy - h * 0.14, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.26, zorder=4)
    else:
        ax.text(cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def draw_circle(ax, cx, cy, r, title, body="", lw=1.8, title_fs=8.9, body_fs=7.5):
    ax.add_patch(
        patches.Circle((cx, cy), r, facecolor="white", edgecolor="black", linewidth=lw, zorder=3)
    )
    if body:
        ax.text(cx, cy + r * 0.38, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, cy - r * 0.17, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.24, zorder=4)
    else:
        ax.text(cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def draw_store(ax, cx, cy, w, h, title, body="", lw=1.8, title_fs=9.1, body_fs=7.8):
    x_l, x_r = cx - w / 2, cx + w / 2
    y_b, y_t = cy - h / 2, cy + h / 2
    ax.add_patch(patches.Rectangle((x_l, y_b), w, h, facecolor="white", edgecolor="none", zorder=2))
    ax.plot([x_l, x_r], [y_t, y_t], color="black", linewidth=lw, zorder=3)
    ax.plot([x_l, x_r], [y_b, y_b], color="black", linewidth=lw, zorder=3)
    ax.text(cx, cy + h * 0.25, title, fontsize=title_fs, fontweight="bold",
            ha="center", va="center", color="black", zorder=4)
    ax.text(cx, cy - h * 0.16, body, fontsize=body_fs,
            ha="center", va="center", color="#111111", linespacing=1.24, zorder=4)


def draw_arrow(ax, x1, y1, x2, y2, label="", lx=None, ly=None, lw=1.6):
    arr = FancyArrowPatch((x1, y1), (x2, y2),
                          arrowstyle="-|>", mutation_scale=15,
                          linewidth=lw, color="black", zorder=2)
    ax.add_patch(arr)
    if label:
        tx = lx if lx is not None else (x1 + x2) / 2
        ty = ly if ly is not None else (y1 + y2) / 2
        ax.text(tx, ty, label, fontsize=7.9, style="italic", ha="center", va="center",
                color="black", bbox=dict(boxstyle="square,pad=0.12", facecolor="white", edgecolor="none"), zorder=5)


def render_png():
    fig, ax = plt.subplots(figsize=(13.8, 16.4), dpi=DPI)
    ax.set_xlim(0, 16.4)
    ax.set_ylim(-1.6, 18.0)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(8.2, 17.55, "SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — KIẾN TRÚC DỰ BÁO 2 TẦNG (THỜI TIẾT → PHỤ TẢI)",
            fontsize=13.0, fontweight="bold", ha="center", va="center", color="black")
    ax.text(8.2, 17.02, "Tầng 1: Dự báo 6 biến khí tượng (≤ t−1)  →  Tầng 2: Đối chuẩn M0 (Pure Past), M1 (Oracle) & Two-Stage (Ex-ante)",
            fontsize=9.6, style="italic", ha="center", va="center", color="#222222")

    ax.add_patch(patches.Rectangle((0.35, 9.85), 15.7, 6.65, facecolor="none", edgecolor="#555555",
                                   linewidth=1.1, linestyle="--", zorder=1))
    ax.text(0.60, 16.25, "TẦNG 1: DỰ BÁO 6 BIẾN KHÍ TƯỢNG GIỜ t (CHỈ DÙNG LỊCH SỬ ≤ t−1)",
            fontsize=8.6, fontweight="bold", ha="left", va="center", color="#222222")

    ax.add_patch(patches.Rectangle((0.35, 1.40), 15.7, 7.65, facecolor="none", edgecolor="#555555",
                                   linewidth=1.1, linestyle="--", zorder=1))
    ax.text(0.60, 8.82, "TẦNG 2: DỰ BÁO PHỤ TẢI NGẮN HẠN H = 1h (3 MÔ HÌNH × 5 SEEDS × 3 CHẾ ĐỘ)",
            fontsize=8.6, fontweight="bold", ha="left", va="center", color="#222222")

    y_top = 14.85
    x_s1a, x_s1b, x_sel = 2.95, 8.2, 13.75
    draw_store(ax, 2.35, y_top, 3.4, 1.55, "Feature Store & Scaler",
               "hourly_feature_store.csv\nTrain 20.063h | Calib 1.464h\nTest 3.336h (Gap 7d)")
    draw_rect(ax, 8.2, y_top, 4.7, 1.55, "Dữ liệu khí tượng quá khứ (≤ t−1)",
              "6 biến thời tiết: trễ t−1, t−2, t−3, t−24, t−48\n+ 7 biến lịch/Fourier giờ t & hài tuần hoàn\n+ Mặt nạ giờ ban đêm rút từ Train")
    draw_store(ax, x_sel, y_top, 3.3, 1.55, "Kho đánh giá Tầng 1",
               "two_stage_weather\n_quality.csv\n(So với Persistence)")

    draw_arrow(ax, 4.05, y_top, 5.85, y_top, "Đọc dữ liệu", ly=y_top + 0.30)

    y_s1 = 11.82
    r_s1 = 1.40

    y_b_s1 = 13.62
    ax.plot([8.2, 8.2], [y_top - 0.775, y_b_s1], color="black", lw=1.6, zorder=2)
    ax.plot([x_s1a, x_s1b], [y_b_s1, y_b_s1], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, x_s1a, y_b_s1, x_s1a, y_s1 + r_s1)
    draw_arrow(ax, x_s1b, y_b_s1, x_s1b, y_s1 + r_s1)

    draw_circle(ax, x_s1a, y_s1, r_s1, "P1a. XGBoost Tầng 1\n(Chen & Guestrin, 2016)",
                "• 600 cây, depth=5, lr=0,03\n• Chọn cho 4 biến:\n  Nhiệt, Ẩm, Bức xạ, Gió\n  (Thắng trên Calib)")
    draw_circle(ax, x_s1b, y_s1, r_s1, "P1b. Harmonic + AR(24)\n(Nedellec et al., 2014)",
                "• Hồi quy Fourier + AR(24)\n• Chọn cho 2 biến:\n  Độ che phủ mây, Mưa\n  (Thắng trên Calib)")
    draw_circle(ax, x_sel, y_s1, r_s1, "P1c. Tuyển chọn Calib\n& Ràng buộc vật lý",
                "• Chọn MAE min trên Calib\n• Solar=0 ban đêm (Train)\n• Ẩm/Mây ∈ [0,100]\n• Gió/Mưa ≥ 0")

    dx_bot = math.sqrt(r_s1**2 - 0.35**2)
    dx_top = math.sqrt(r_s1**2 - 0.15**2)
    ax.plot([x_s1a, x_s1a], [y_s1 - r_s1, 10.12], color="black", lw=1.5, zorder=2)
    ax.plot([x_s1a, 11.95], [10.12, 10.12], color="black", lw=1.5, zorder=2)
    ax.plot([11.95, 11.95], [10.12, y_s1 - 0.35], color="black", lw=1.5, zorder=2)
    draw_arrow(ax, 11.95, y_s1 - 0.35, x_sel - dx_bot, y_s1 - 0.35)
    draw_arrow(ax, x_s1b + dx_top, y_s1 + 0.15, x_sel - dx_top, y_s1 + 0.15, "Dự báo 6 biến", ly=y_s1 + 0.45)

    draw_arrow(ax, x_sel, y_s1 + r_s1, x_sel, y_top - 0.775, "MAE / RMSE / R²", lx=14.75, ly=13.62)

    y_w = 7.85
    draw_rect(ax, 8.2, y_w, 9.2, 1.28, "Tập đầu vào thời tiết giờ t cho Tầng 2 (3 chế độ so sánh)",
              "• M0 (Pure Past): Không dùng thời tiết giờ t (chỉ lag ≤ t−1)\n"
              "• M1 (Oracle): Thời tiết quan trắc thật W_t  |  • Two-Stage (Ex-ante): Dự báo Ŵ_t từ Tầng 1")

    ax.plot([x_sel, x_sel], [y_s1 - r_s1, 9.48], color="black", lw=1.6, zorder=2)
    ax.plot([x_sel, 8.2], [9.48, 9.48], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, 8.2, 9.48, 8.2, y_w + 0.64, "Ŵ_t (6 biến chuẩn hóa vật lý)", lx=11.0, ly=9.48)

    y_m = 5.25
    r_m = 1.42
    x_xgb, x_s4d, x_sm = 2.85, 8.2, 13.55

    y_b2 = 7.02
    ax.plot([8.2, 8.2], [y_w - 0.65, y_b2], color="black", lw=1.6, zorder=2)
    ax.plot([x_xgb, x_sm], [y_b2, y_b2], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, x_xgb, y_b2, x_xgb, y_m + r_m)
    draw_arrow(ax, x_s4d, y_b2, x_s4d, y_m + r_m)
    draw_arrow(ax, x_sm, y_b2, x_sm, y_m + r_m)

    draw_circle(ax, x_xgb, y_m, r_m, "P2a. XGBoost (16b — Diff-1)",
                "• Bảng 2D (Δy_t = y_t - y_{t-1})\n• M0: 6 cột wx_lag1\n• M1/2-Stage: W_t / Ŵ_t\n• d=6, lr=0,05, 5 Seeds")
    draw_circle(ax, x_s4d, y_m, r_m, "P2b. iTransformer (14 kênh)",
                "• Tensor 3D [N×168h×14]\n• Pre-Norm, anchor=last\n• M0: nf=0 | M1/TS: nf=6\n• d=64, L1, 18ep × 5 Seeds")
    draw_circle(ax, x_sm, y_m, r_m, "P2c. S-Mamba (14 kênh)",
                "• Tensor 3D [N×168h×14]\n• Selective SSM, anchor=last\n• M0: nf=0 | M1/TS: nf=6\n• d=64, MSE, 8ep × 5 Seeds")

    y_p = 2.40
    draw_rect(ax, 8.2, y_p, 10.6, 1.30, "Chuỗi dự báo phụ tải ŷ_t trên Test (3.336 giờ)",
              "3 mô hình × 3 chế độ (M0 Pure Past, M1 Oracle, Two-Stage Ex-ante) × 5 Seeds\n(Tính Mean ± Std qua 5 Seeds và chuỗi trung bình Ensemble 5 Seeds)")

    y_b3 = 3.42
    ax.plot([x_xgb, x_sm], [y_b3, y_b3], color="black", lw=1.6, zorder=2)
    ax.plot([x_xgb, x_xgb], [y_m - r_m, y_b3], color="black", lw=1.6, zorder=2)
    ax.plot([x_s4d, x_s4d], [y_m - r_m, y_b3], color="black", lw=1.6, zorder=2)
    ax.plot([x_sm, x_sm], [y_m - r_m, y_b3], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, 8.2, y_b3, 8.2, y_p + 0.65)

    y_end = -0.15
    draw_circle(ax, 3.1, y_end, 1.25, "P3. Đối chuẩn &\nKiểm định thống kê",
                "• Δ_vs_M0 & Δ_weather\n• DM (HAC h=24), Holm\n• Bootstrap 95%, biên 1%")
    draw_rect(ax, 8.6, y_end, 4.3, 1.40, "Bảng kết quả đối chuẩn 2 Tầng",
              "MAE, RMSE, WAPE (Mean ± Std)\nCI 95%, p_Holm & Kết luận đối xứng\n4 kết cục cho từng mô hình")
    draw_store(ax, 14.05, y_end, 3.4, 1.40, "Kho kết quả 2 Tầng",
               "two_stage_load\n_benchmark.csv\n&_per_seed.csv")

    ax.plot([8.2, 8.2], [y_p - 0.65, 1.15], color="black", lw=1.6, zorder=2)
    ax.plot([8.2, 3.1], [1.15, 1.15], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, 3.1, 1.15, 3.1, y_end + 1.25)
    draw_arrow(ax, 3.1 + 1.25, y_end, 8.6 - 2.15, y_end, "Tổng hợp", ly=y_end + 0.28)
    draw_arrow(ax, 8.6 + 2.15, y_end, 14.05 - 1.70, y_end, "Lưu CSV", ly=y_end + 0.28)

    plt.tight_layout(pad=0.20)
    p = os.path.join(OUT_DIR, "dfd_two_stage_weather_load_bw.png")
    plt.savefig(p, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] {p}")


def build_drawio():
    ST_RECT = "rounded=0;whiteSpace=wrap;html=1;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.8;fontFamily=Arial;fontSize=11;fontColor=#000000;spacing=6;"
    ST_CIRC = "ellipse;whiteSpace=wrap;html=1;aspect=fixed;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.8;fontFamily=Arial;fontSize=10.5;fontColor=#000000;spacing=8;"
    ST_STR  = "shape=partialRectangle;whiteSpace=wrap;html=1;top=1;bottom=1;left=0;right=0;fillColor=#FFFFFF;strokeColor=#000000;strokeWidth=1.8;fontFamily=Arial;fontSize=11;fontColor=#000000;spacing=6;"
    ST_EDGE = "edgeStyle=orthogonalEdgeStyle;rounded=0;orthogonalLoop=1;jettySize=auto;html=1;strokeColor=#000000;strokeWidth=1.6;endArrow=block;endFill=1;fontFamily=Arial;fontSize=10;fontStyle=2;labelBackgroundColor=#FFFFFF;fontColor=#000000;"
    ST_TXT  = "text;html=1;strokeColor=none;fillColor=none;align=center;verticalAlign=middle;whiteSpace=wrap;rounded=0;fontFamily=Arial;fontColor=#000000;"
    ST_GRP  = "rounded=0;whiteSpace=wrap;html=1;fillColor=none;strokeColor=#555555;strokeWidth=1.1;dashed=1;verticalAlign=top;align=left;spacingTop=6;spacingLeft=10;fontFamily=Arial;fontSize=11;fontStyle=1;fontColor=#222222;"

    mxfile = ET.Element("mxfile", host="app.diagrams.net", version="24.7.17")
    diag = ET.SubElement(mxfile, "diagram", id="dfd-two-stage", name="DFD Kiến trúc 2 Tầng")
    model = ET.SubElement(diag, "mxGraphModel", dx="1422", dy="794", grid="1", gridSize="10",
                          guides="1", tooltips="1", connect="1", arrows="1", fold="1",
                          page="1", pageScale="1", pageWidth="1200", pageHeight="1480", math="0", shadow="0")
    r = ET.SubElement(model, "root")
    ET.SubElement(r, "mxCell", id="0")
    ET.SubElement(r, "mxCell", id="1", parent="0")

    def v(cid, val, st, x, y, w, h):
        c = ET.SubElement(r, "mxCell", id=cid, value=val, style=st, vertex="1", parent="1")
        ET.SubElement(c, "mxGeometry", x=str(x), y=str(y), width=str(w), height=str(h), **{"as": "geometry"})

    def e(cid, s, t, lbl="", ex=None, ey=None, enx=None, eny=None):
        st = ST_EDGE
        if ex is not None: st += f"exitX={ex};exitY={ey};exitDx=0;exitDy=0;"
        if enx is not None: st += f"entryX={enx};entryY={eny};entryDx=0;entryDy=0;"
        c = ET.SubElement(r, "mxCell", id=cid, value=lbl, style=st, edge="1", parent="1", source=s, target=t)
        ET.SubElement(c, "mxGeometry", relative="1", **{"as": "geometry"})

    v("t0", "<b>SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — KIẾN TRÚC DỰ BÁO 2 TẦNG (THỜI TIẾT → PHỤ TẢI)</b>", ST_TXT + "fontSize=15;", 50, 15, 1100, 30)
    v("t1", "<i>Tầng 1: Dự báo 6 biến khí tượng (≤ t−1)  →  Tầng 2: Đối chuẩn M0 (Pure Past), M1 (Oracle) &amp; Two-Stage (Ex-ante)</i>", ST_TXT + "fontSize=11.5;", 50, 45, 1100, 24)

    v("g1", "TẦNG 1: DỰ BÁO 6 BIẾN KHÍ TƯỢNG GIỜ t (CHỈ DÙNG LỊCH SỬ ≤ t−1)", ST_GRP, 30, 85, 1140, 470)
    v("g2", "TẦNG 2: DỰ BÁO PHỤ TẢI NGẮN HẠN H = 1h (3 MÔ HÌNH × 5 SEEDS × 3 CHẾ ĐỘ)", ST_GRP, 30, 585, 1140, 610)

    v("fs", "<b>Feature Store &amp; Scaler</b><br/><br/>hourly_feature_store.csv<br/>Train 20.063h | Calib 1.464h<br/>Test 3.336h (Gap 7d)", ST_STR, 55, 140, 250, 115)
    v("dw", "<b>Dữ liệu khí tượng quá khứ (≤ t−1)</b><br/><br/>6 biến thời tiết: trễ t−1, t−2, t−3, t−24, t−48<br/>+ 7 biến lịch/Fourier giờ t &amp; hài tuần hoàn<br/>+ Mặt nạ giờ ban đêm rút từ Train", ST_RECT, 410, 140, 360, 115)
    v("sk1", "<b>Kho đánh giá Tầng 1</b><br/><br/>two_stage_weather_quality.csv<br/>(So với Persistence)", ST_STR, 885, 140, 255, 115)

    v("p1a", "<b>P1a. XGBoost Tầng 1</b><br/><i>(Chen &amp; Guestrin, 2016)</i><br/><br/>• 600 cây, depth=5<br/>• Chọn cho 4 biến:<br/>Nhiệt, Ẩm, Bức xạ, Gió", ST_CIRC, 110, 315, 205, 205)
    v("p1b", "<b>P1b. Harmonic + AR(24)</b><br/><i>(Nedellec et al., 2014)</i><br/><br/>• Hồi quy Fourier + AR(24)<br/>• Chọn cho 2 biến:<br/>Mây, Lượng mưa", ST_CIRC, 490, 315, 205, 205)
    v("p1c", "<b>P1c. Tuyển chọn Calib<br/>&amp; Ràng buộc vật lý</b><br/><br/>• Chọn MAE min trên Calib<br/>• Solar=0 ban đêm (Train)<br/>• Biên [0,100] &amp; ≥ 0", ST_CIRC, 905, 315, 205, 205)

    e("e1", "fs", "dw", "Đọc dữ liệu", 1, 0.5, 0, 0.5)
    e("e2a", "dw", "p1a", "", 0.5, 1, 0.5, 0)
    e("e2b", "dw", "p1b", "", 0.5, 1, 0.5, 0)
    e("e3a", "p1a", "p1c", "", 0.5, 1, 0.15, 0.85)
    e("e3b", "p1b", "p1c", "Dự báo 6 biến", 1, 0.5, 0, 0.5)
    e("e4", "p1c", "sk1", "MAE / RMSE / R²", 0.5, 0, 0.5, 1)

    v("dw2", "<b>Tập đầu vào thời tiết giờ t cho Tầng 2 (3 chế độ so sánh)</b><br/><br/>• M0 (Pure Past): Không dùng thời tiết giờ t (chỉ lag ≤ t−1)<br/>• M1 (Oracle): Thời tiết quan trắc thật W_t  |  • Two-Stage (Ex-ante): Dự báo Ŵ_t từ Tầng 1", ST_RECT, 250, 635, 700, 95)
    e("e5", "p1c", "dw2", "Ŵ_t (6 biến chuẩn hóa vật lý)", 0.5, 1, 0.5, 0)

    v("p2a", "<b>P2a. XGBoost (16 biến — Diff-1)</b><br/><br/>• Bảng 2D (Δy_t = y_t - y_{t-1})<br/>• M0: 6 cột wx_lag1<br/>• M1/2-Stage: W_t / Ŵ_t<br/>• d=6, lr=0,05, 5 Seeds", ST_CIRC, 110, 795, 205, 205)
    v("p2b", "<b>P2b. iTransformer (14 kênh)</b><br/><br/>• Tensor 3D [N×168h×14]<br/>• Pre-Norm, anchor=last<br/>• M0: nf=0 | M1/TS: nf=6<br/>• d=64, L1, 18ep × 5 Seeds", ST_CIRC, 495, 795, 205, 205)
    v("p2c", "<b>P2c. S-Mamba (14 kênh)</b><br/><br/>• Tensor 3D [N×168h×14]<br/>• Selective SSM, anchor=last<br/>• M0: nf=0 | M1/TS: nf=6<br/>• d=64, MSE, 8ep × 5 Seeds", ST_CIRC, 885, 795, 205, 205)
    e("e6a", "dw2", "p2a", "", 0.5, 1, 0.5, 0)
    e("e6b", "dw2", "p2b", "", 0.5, 1, 0.5, 0)
    e("e6c", "dw2", "p2c", "", 0.5, 1, 0.5, 0)

    v("dp", "<b>Chuỗi dự báo phụ tải ŷ_t trên Test (3.336 giờ)</b><br/><br/>3 mô hình × 3 chế độ (M0 Pure Past, M1 Oracle, Two-Stage Ex-ante) × 5 Seeds<br/>(Tính Mean ± Std qua 5 Seeds và chuỗi trung bình Ensemble 5 Seeds)", ST_RECT, 210, 1065, 780, 95)
    e("e7a", "p2a", "dp", "", 0.5, 1, 0.2, 0)
    e("e7b", "p2b", "dp", "", 0.5, 1, 0.5, 0)
    e("e7c", "p2c", "dp", "", 0.5, 1, 0.8, 0)

    v("p3", "<b>P3. Đối chuẩn &amp;<br/>Kiểm định thống kê</b><br/><br/>• Δ_vs_M0 &amp; Δ_weather<br/>• DM (HAC h=24), Holm<br/>• Bootstrap 95%, biên 1%", ST_CIRC, 125, 1255, 190, 190)
    v("dres", "<b>Bảng kết quả đối chuẩn 2 Tầng</b><br/><br/>MAE, RMSE, WAPE (Mean ± Std)<br/>CI 95%, p_Holm &amp; Kết luận đối xứng<br/>4 kết cục cho từng mô hình", ST_RECT, 445, 1295, 340, 110)
    v("sres", "<b>Kho kết quả 2 Tầng</b><br/><br/>two_stage_load_benchmark.csv<br/>&amp; two_stage_load_per_seed.csv", ST_STR, 895, 1295, 255, 110)

    e("e8", "dp", "p3", "", 0.5, 1, 0.5, 0)
    e("e9", "p3", "dres", "Tổng hợp", 1, 0.5, 0, 0.5)
    e("e10", "dres", "sres", "Lưu CSV", 1, 0.5, 0, 0.5)

    raw = ET.tostring(mxfile, encoding="utf-8")
    pretty = minidom.parseString(raw).toprettyxml(indent="  ", encoding="utf-8")
    lines = [ln for ln in pretty.decode("utf-8").splitlines() if ln.strip()]
    out_dio = os.path.join(OUT_DIR, "dfd_two_stage_weather_load.drawio")
    with open(out_dio, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"[OK] {out_dio}")


if __name__ == "__main__":
    render_png()
    build_drawio()

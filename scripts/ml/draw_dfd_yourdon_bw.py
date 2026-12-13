import os
import shutil
import matplotlib.pyplot as plt
import matplotlib.patches as patches
from matplotlib.patches import FancyArrowPatch

OUT_DIR = "data_exports/ml_results"
ART_DIR = os.path.join("data_exports", "ml_results")
DPI = 300
os.makedirs(OUT_DIR, exist_ok=True)
plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial"]


def draw_rect(ax, cx, cy, w, h, title, body="", lw=1.8, title_fs=9.5, body_fs=8.1):
    ax.add_patch(
        patches.Rectangle(
            (cx - w / 2, cy - h / 2), w, h,
            facecolor="white", edgecolor="black", linewidth=lw, zorder=3
        )
    )
    if body:
        ax.text(cx, cy + h * 0.26, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, cy - h * 0.14, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.28, zorder=4)
    else:
        ax.text(cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def draw_circle(ax, cx, cy, r, title, body="", lw=1.8, title_fs=9.1, body_fs=7.8):
    ax.add_patch(
        patches.Circle(
            (cx, cy), r, facecolor="white", edgecolor="black", linewidth=lw, zorder=3
        )
    )
    if body:
        ax.text(cx, cy + r * 0.37, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, cy - r * 0.17, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.24, zorder=4)
    else:
        ax.text(cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def draw_store_yourdon(ax, cx, cy, w, h, title, body="", lw=1.8, title_fs=9.3, body_fs=8.0):
    x_l, x_r = cx - w / 2, cx + w / 2
    y_b, y_t = cy - h / 2, cy + h / 2
    ax.add_patch(patches.Rectangle((x_l, y_b), w, h, facecolor="white", edgecolor="none", zorder=2))
    ax.plot([x_l, x_r], [y_t, y_t], color="black", linewidth=lw, zorder=3)
    ax.plot([x_l, x_r], [y_b, y_b], color="black", linewidth=lw, zorder=3)
    if body:
        ax.text(cx, cy + h * 0.25, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, cy - h * 0.15, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.26, zorder=4)
    else:
        ax.text(cx, cy, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)


def draw_arrow(ax, x1, y1, x2, y2, label="", lx=None, ly=None, lw=1.6):
    arr = FancyArrowPatch((x1, y1), (x2, y2),
                          arrowstyle="-|>", mutation_scale=15,
                          linewidth=lw, color="black", zorder=2)
    ax.add_patch(arr)
    if label:
        tx = lx if lx is not None else (x1 + x2) / 2
        ty = ly if ly is not None else (y1 + y2) / 2
        ax.text(tx, ty, label, fontsize=8.0, style="italic", ha="center", va="center",
                color="black", bbox=dict(boxstyle="square,pad=0.12", facecolor="white", edgecolor="none"), zorder=5)


def draw_legend_yourdon(ax, x0, y0, w, h=1.05):
    ax.add_patch(patches.Rectangle((x0, y0), w, h, facecolor="white", edgecolor="black",
                                   linewidth=1.15, linestyle="--", zorder=1))
    cy = y0 + h / 2
    ax.text(x0 + 0.90, cy, "CHÚ GIẢI:", fontsize=9.0, fontweight="bold", ha="center", va="center")

    rx = x0 + 1.95
    ax.add_patch(patches.Rectangle((rx, cy - 0.27), 0.90, 0.54, facecolor="white", edgecolor="black", lw=1.45))
    ax.text(rx + 1.08, cy, "Hình chữ nhật: Dữ liệu (Data)", fontsize=8.6, ha="left", va="center")

    cx = x0 + w * 0.49
    ax.add_patch(patches.Circle((cx, cy), 0.30, facecolor="white", edgecolor="black", lw=1.45))
    ax.text(cx + 0.46, cy, "Hình tròn: Cách xử lý (Process)", fontsize=8.6, ha="left", va="center")

    sx = x0 + w * 0.78
    ax.plot([sx, sx + 0.82], [cy + 0.24, cy + 0.24], color="black", lw=1.55)
    ax.plot([sx, sx + 0.82], [cy - 0.24, cy - 0.24], color="black", lw=1.55)
    ax.text(sx + 0.98, cy, "Nơi lưu trữ (Store)", fontsize=8.6, ha="left", va="center")


def draw_overall_ml_dfd(filename="dfd_yourdon_ml_overall.png"):
    fig, ax = plt.subplots(figsize=(13.5, 16.2), dpi=DPI)
    ax.set_xlim(0, 16)
    ax.set_ylim(-1.65, 17.95)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(8.0, 17.55, "SƠ ĐỒ LUỒNG DỮ LIỆU (DATA FLOW DIAGRAM) — TẦNG HỌC MÁY",
            fontsize=14.0, fontweight="bold", ha="center", va="center", color="black")
    ax.text(8.0, 17.05, "Dự báo Phụ tải Ngắn hạn (H = 1h) & Định lượng Bất định Conformal",
            fontsize=10.0, style="italic", ha="center", va="center", color="#222222")

    y1 = 15.10
    draw_store_yourdon(ax, 2.2, y1, 3.3, 1.55, "Tầng Gold Lakehouse",
                       "Iceberg + Trino\n(fact_load, fact_weather,\nfact_gen, dim_time)", title_fs=9.2, body_fs=7.9)
    draw_rect(ax, 7.6, y1, 4.3, 1.70, "Dữ liệu chuỗi thời gian thô",
              "25.199 giờ liên tục (34 trường)\n• Phụ tải quốc gia & 3 miền\n• 12 nguồn phát, 7 khí tượng, lịch", title_fs=9.4, body_fs=8.0)
    draw_circle(ax, 13.4, y1, 1.40, "P1. Lọc & Tạo\nđặc trưng",
                "• Loại 12 nguồn phát\n• Lọc |r| > 0,95 & PACF\n• Tạo trễ & biến trượt", title_fs=9.0, body_fs=7.6)
    draw_arrow(ax, 3.85, y1, 5.45, y1, "Truy vấn SQL", ly=y1 + 0.30)
    draw_arrow(ax, 9.75, y1, 12.00, y1, "Đầu vào", ly=y1 + 0.30)

    y2 = 12.05
    draw_store_yourdon(ax, 13.4, y2, 3.3, 1.55, "Feature Store",
                       "hourly_feature_store.csv\n(16 biến chuẩn &\n43 biến mở rộng)", title_fs=9.2, body_fs=7.9)
    draw_circle(ax, 8.0, y2, 1.45, "P2. Phân hoạch\n& Chuẩn hóa",
                "• 5 đoạn: Train (20.063h)\n  Gap 7d | Calib (1.464h)\n  Gap 7d | Test (3.336h)\n• Fit Scaler trên Train", title_fs=9.0, body_fs=7.5)
    draw_store_yourdon(ax, 2.2, y2, 3.3, 1.55, "Kho tham số Scaler",
                       "StandardScaler\n(Đóng băng từ tập\nFinal Train)", title_fs=9.2, body_fs=7.9)
    draw_arrow(ax, 13.4, y1 - 1.40, 13.4, y2 + 0.775, "Ghi lưu", lx=14.1)
    draw_arrow(ax, 11.75, y2, 9.45, y2, "Đọc bảng biến", ly=y2 + 0.30)
    draw_arrow(ax, 6.55, y2, 3.85, y2, "Lưu & đóng băng", ly=y2 + 0.30)

    y3 = 9.25
    x_xgb, x_s4d, x_sm = 2.6, 8.0, 13.4
    y_bus1 = 10.30
    ax.plot([8.0, 8.0], [y2 - 1.45, y_bus1], color="black", lw=1.6, zorder=2)
    ax.plot([x_xgb, x_sm], [y_bus1, y_bus1], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, x_xgb, y_bus1, x_xgb, y3 + 0.775)
    draw_arrow(ax, x_s4d, y_bus1, x_s4d, y3 + 0.775)
    draw_arrow(ax, x_sm, y_bus1, x_sm, y3 + 0.775)

    draw_rect(ax, x_xgb, y3, 4.2, 1.55, "Dữ liệu Bảng phẳng 2D",
              "Kích thước: [N × 16 cột]\n13 ngoại sinh + 3 trễ (LOCF)\nMục tiêu sai phân Δy_t = y_t - y_{t-1}", title_fs=9.3, body_fs=7.7)
    draw_rect(ax, x_s4d, y3, 4.3, 1.55, "Tensor chuỗi 3D (Đảo biến)",
              "Kích thước: [N × 168h × 14 kênh]\nPhụ tải (LOCF) + 13 ngoại sinh\n(Nhúng mỗi biến → 1 token)", title_fs=9.3, body_fs=7.7)
    draw_rect(ax, x_sm, y3, 4.2, 1.55, "Tensor chuỗi 3D (Đảo biến)",
              "Kích thước: [N × 168h × 14 kênh]\nPhụ tải (LOCF) + 13 ngoại sinh\n(Không cần tạo cột trễ)", title_fs=9.3, body_fs=7.7)

    y4 = 6.55
    r_mod = 1.36
    draw_circle(ax, x_xgb, y4, r_mod, "P3a. Huấn luyện\nXGBoost (Diff-1)",
                "• 1500 cây (ES=40), d=6\n• lr=0,05, mcw=5, hist\n• Chạy 5 Seeds", title_fs=8.8, body_fs=7.4)
    draw_circle(ax, x_s4d, y4, r_mod, "P3b. Huấn luyện\niTransformer",
                "• 2 lớp Pre-Norm (4 heads)\n• d=64, L=168h, anchor=last\n• L1, Warmup 18ep × 5 Seeds", title_fs=8.8, body_fs=7.3)
    draw_circle(ax, x_sm, y4, r_mod, "P3c. Huấn luyện\nS-Mamba (Selective)",
                "• 2 block quét 2 chiều\n• d=64, L=168h, anchor=last\n• MSE, Warmup 8ep × 5 Seeds", title_fs=8.8, body_fs=7.3)
    draw_arrow(ax, x_xgb, y3 - 0.775, x_xgb, y4 + r_mod)
    draw_arrow(ax, x_s4d, y3 - 0.775, x_s4d, y4 + r_mod)
    draw_arrow(ax, x_sm, y3 - 0.775, x_sm, y4 + r_mod)

    y5 = 4.10
    draw_rect(ax, 8.0, y5, 7.6, 1.25, "Chuỗi dữ liệu dự báo điểm (ŷ_t)",
              "Tập dự báo điểm của 3 mô hình (XGBoost, iTransformer, S-Mamba) × 5 Seeds\ntrên tập Hiệu chuẩn Calib (1.464 giờ) và tập Kiểm thử Test (3.336 giờ)", title_fs=9.3, body_fs=7.9)
    y_bus2 = 4.95
    ax.plot([x_xgb, x_sm], [y_bus2, y_bus2], color="black", lw=1.6, zorder=2)
    ax.plot([x_xgb, x_xgb], [y4 - r_mod, y_bus2], color="black", lw=1.6, zorder=2)
    ax.plot([x_s4d, x_s4d], [y4 - r_mod, y_bus2], color="black", lw=1.6, zorder=2)
    ax.plot([x_sm, x_sm], [y4 - r_mod, y_bus2], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, 8.0, y_bus2, 8.0, y5 + 0.625)

    y6 = 1.50
    x_p4, x_p5 = 5.65, 10.35
    r_post = 1.28
    draw_circle(ax, x_p4, y6, r_post, "P4. Đối chuẩn &\nKiểm định",
                "• MAE, RMSE, WAPE, R²\n• Diebold-Mariano (HAC)\n• Block Bootstrap 95%", title_fs=8.8, body_fs=7.4)
    draw_circle(ax, x_p5, y6, r_post, "P5. Hiệu chuẩn\nConformal 90%",
                "• Tính s_i = |y_i - ŷ_i|\n  trên Calib (1.464h)\n• Rút phân vị q_0,90", title_fs=8.8, body_fs=7.4)
    y_bus3 = 3.08
    ax.plot([8.0, 8.0], [y5 - 0.625, y_bus3], color="black", lw=1.6, zorder=2)
    ax.plot([x_p4, x_p5], [y_bus3, y_bus3], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, x_p4, y_bus3, x_p4, y6 + r_post)
    draw_arrow(ax, x_p5, y_bus3, x_p5, y6 + r_post)
    ax.text(6.75, y_bus3 + 0.22, "3 mô hình × 5 Seeds", fontsize=7.8, style="italic", ha="center", va="center")
    ax.text(9.35, y_bus3 + 0.22, "S-Mamba (Calib & Test)", fontsize=7.8, style="italic", ha="center", va="center")

    y7 = -0.80
    draw_rect(ax, x_p4, y7, 3.05, 1.35, "Dữ liệu đối chuẩn AI",
              "Bảng tổng hợp 5 Seeds,\nphần dư & biểu đồ lỗi", title_fs=9.1, body_fs=7.8)
    draw_store_yourdon(ax, 1.55, y7, 2.85, 1.35, "Kho kết quả AI",
                       "JSON / CSV đối chuẩn\n(Báo cáo thực nghiệm)", title_fs=8.9, body_fs=7.6)
    draw_rect(ax, x_p5, y7, 3.05, 1.35, "Dữ liệu Điều độ",
              "Dự báo ŷ_t + Dải tin cậy\n[ŷ_t ± q] (Dự phòng quay)", title_fs=9.1, body_fs=7.8)
    draw_store_yourdon(ax, 14.45, y7, 2.85, 1.35, "Iceberg Gold",
                       "fact_ml_day_ahead\n_dispatch (→ Dash 05)", title_fs=8.9, body_fs=7.6)

    draw_arrow(ax, x_p4, y6 - r_post, x_p4, y7 + 0.675)
    draw_arrow(ax, x_p5, y6 - r_post, x_p5, y7 + 0.675)
    draw_arrow(ax, x_p4 - 1.525, y7, 1.55 + 1.425, y7, "Lưu trữ", ly=y7 + 0.28)
    draw_arrow(ax, x_p5 + 1.525, y7, 14.45 - 1.425, y7, "Nạp ngược", ly=y7 + 0.28)

    plt.tight_layout(pad=0.20)
    out_path = os.path.join(OUT_DIR, filename)
    plt.savefig(out_path, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] {out_path}")


def draw_model_dfd(filename, title, subtitle, nodes, arrows_labels):
    fig, ax = plt.subplots(figsize=(15.5, 9.6), dpi=DPI)
    ax.set_xlim(0, 19.2)
    ax.set_ylim(0, 11.4)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(9.6, 10.95, title, fontsize=13.5, fontweight="bold", ha="center", va="center", color="black")
    ax.text(9.6, 10.42, subtitle, fontsize=9.8, style="italic", ha="center", va="center", color="#222222")
    draw_legend_yourdon(ax, 1.2, 9.15, 16.8, 0.95)

    y_top, y_bot = 6.75, 2.15
    x1, x2, x3, x4 = 2.1, 6.75, 11.75, 16.9
    w_str, h_str = 3.3, 1.75
    r_p1, r_p2, r_p3 = 1.52, 1.68, 1.52
    w_rec, h_rec = 3.9, 1.90

    draw_store_yourdon(ax, x1, y_top, w_str, h_str, nodes[0][0], nodes[0][1])
    draw_circle(ax, x2, y_top, r_p1, nodes[1][0], nodes[1][1])
    draw_rect(ax, x3, y_top, w_rec, h_rec, nodes[2][0], nodes[2][1])
    draw_circle(ax, x4, y_top, r_p2, nodes[3][0], nodes[3][1])

    draw_rect(ax, x4, y_bot, 3.85, h_rec, nodes[4][0], nodes[4][1])
    draw_circle(ax, x3, y_bot, r_p3, nodes[5][0], nodes[5][1])
    draw_rect(ax, x2, y_bot, 3.9, h_rec, nodes[6][0], nodes[6][1])
    draw_store_yourdon(ax, x1, y_bot, w_str, h_str, nodes[7][0], nodes[7][1])

    draw_arrow(ax, x1 + w_str / 2, y_top, x2 - r_p1, y_top, arrows_labels[0], ly=y_top + 0.34)
    draw_arrow(ax, x2 + r_p1, y_top, x3 - w_rec / 2, y_top, arrows_labels[1], ly=y_top + 0.34)
    draw_arrow(ax, x3 + w_rec / 2, y_top, x4 - r_p2, y_top, arrows_labels[2], ly=y_top + 0.34)
    draw_arrow(ax, x4, y_top - r_p2, x4, y_bot + h_rec / 2, arrows_labels[3], lx=x4 + 0.95)
    draw_arrow(ax, x4 - 3.85 / 2, y_bot, x3 + r_p3, y_bot, arrows_labels[4], ly=y_bot + 0.34)
    draw_arrow(ax, x3 - r_p3, y_bot, x2 + 3.9 / 2, y_bot, arrows_labels[5], ly=y_bot + 0.34)
    draw_arrow(ax, x2 - 3.9 / 2, y_bot, x1 + w_str / 2, y_bot, arrows_labels[6], ly=y_bot + 0.34)

    plt.tight_layout(pad=0.25)
    out_path = os.path.join(OUT_DIR, filename)
    plt.savefig(out_path, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] {out_path}")


if __name__ == "__main__":
    draw_overall_ml_dfd("dfd_yourdon_ml_overall.png")

    draw_model_dfd(
        filename="dfd_yourdon_xgboost.png",
        title="SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — MÔ HÌNH XGBOOST (16 BIẾN CHUẨN — DIFF-1)",
        subtitle="Cấu trúc Bảng phẳng 2D kết hợp Sai phân bậc 1 (Δy_t = y_t - y_{t-1}) & Bộ lọc SCADA LOCF",
        nodes=[
            ("Feature Store & LOCF", "hourly_feature_store.csv\nBộ lọc SCADA LOCF (≤ t-1)\nGiữ nguyên y_calib & y_test"),
            ("P1. Trích xuất\nBảng 2D (16 cột)", "• 13 biến ngoại sinh\n• 3 trễ (t-1, t-2, t-24)\n• Mục tiêu Δy_t = y_t - y_{t-1}\n• 10% đuôi Train làm Val"),
            ("Ma trận Bảng phẳng 2D", "Train: [18.057 × 16]\nVal nội bộ: [2.006 × 16]\nCalib: [1.464 × 16]\nTest: [3.336 × 16]"),
            ("P2. Huấn luyện\nXGBoost (5 Seeds)", "• 1500 cây (hist), d=6\n• lr=0,05, mcw=5, sub=0,8\n• Early stopping = 40\n• ŷ_t = y_{t-1} + Δŷ_t"),
            ("Chuỗi dự báo điểm (ŷ_t)", "Dự báo phụ tải (MW)\ntrên Calib (1.464h)\nvà Test (3.336h)\ncho 5 Seeds độc lập"),
            ("P3. Đánh giá &\nPhân tầng tải", "• Tính MAE, RMSE, WAPE\n• R², Bias & ngoại suy\n  đỉnh > 55.415 MW\n• Hour-Conditioned ACI"),
            ("Dữ liệu kết quả XGBoost", "Bảng chỉ số 5 Seeds\n(Mean ± Std, ddof=1),\nphần dư & sai số đỉnh"),
            ("Kho kết quả AI", "unified_benchmark.json\n& Bảng đối chuẩn 3.5")
        ],
        arrows_labels=["Đọc 16 biến", "Tạo Δy_t", "Huấn luyện", "Suy luận ŷ_t", "Đánh giá", "Tổng hợp", "Lưu trữ"]
    )

    draw_model_dfd(
        filename="dfd_yourdon_itransformer.png",
        title="SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — MÔ HÌNH iTRANSFORMER (14 KÊNH CHUẨN)",
        subtitle="Transformer Đảo biến Pre-Norm (L = 168h, RevIN + anchor=last, Liu et al., ICLR 2024)",
        nodes=[
            ("Feature Store & LOCF", "hourly_feature_store.csv\n(14 kênh gốc + LOCF)\nStandardScaler đóng băng"),
            ("P1. Tạo cửa sổ\ntrượt 168h (14k)", "• 1 kênh Phụ tải (168h)\n• 13 kênh Ngoại sinh\n• RevIN + anchor = last\n• Cắt cửa sổ L = 168h"),
            ("Tensor chuỗi 3D Chuẩn", "Kích thước [N × 168h × 14]\nĐảo chiều → 14 token biến\nTrain: 19.895 | Calib: 1.464\nTest: 3.336 chuỗi"),
            ("P2. Nhúng 168→64 &\n2 Lớp Pre-Norm Attn", "• Multi-Head Self-Attention\n• 4 heads, d=64, 77.953 ts\n• L1 Loss, Warmup+Cosine\n• lr=0,003, 18ep × 5 Seeds"),
            ("Chuỗi dự báo điểm (ŷ_t)", "Lấy token mục tiêu (kênh 0)\nCộng neo y_{t-1} & giải RevIN\ntrên Calib (1.464h)\nvà Test (3.336h)"),
            ("P3. Đối chuẩn &\nConformal 90%", "• Tính MAE, RMSE, WAPE\n• Kiểm định DM (HAC)\n• Hour-Conditioned ACI 90%\n• Độ nhạy O(F²) 43 kênh"),
            ("Dữ liệu kết quả iTrans.", "Chỉ số 5 Seeds (Mean±Std)\nDải Conformal 90%, Bias\n& sai số vùng đỉnh"),
            ("Kho kết quả AI", "unified_benchmark.json\n& Bảng đối chuẩn 3.5")
        ],
        arrows_labels=["Đọc 14 kênh", "Tạo Tensor 3D", "Huấn luyện", "Suy luận ŷ_t", "Đánh giá", "Tổng hợp", "Lưu trữ"]
    )

    draw_model_dfd(
        filename="dfd_yourdon_smamba.png",
        title="SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — MÔ HÌNH S-MAMBA & CONFORMAL PREDICTION",
        subtitle="Selective SSM 2 chiều (L = 168h, 14 kênh, anchor=last) + Hour-Conditioned ACI 90%",
        nodes=[
            ("Feature Store & LOCF", "hourly_feature_store.csv\n(14 kênh gốc + LOCF)\nStandardScaler đóng băng"),
            ("P1. Tạo cửa sổ\ntrượt 168h (14k)", "• 1 kênh Phụ tải (168h)\n• 13 kênh Ngoại sinh\n• RevIN + anchor = last\n• Cắt cửa sổ L = 168h"),
            ("Tensor chuỗi 3D Chuẩn", "Kích thước [N × 168h × 14]\nTrain: 19.895 chuỗi\nCalib: 1.464 chuỗi\nTest: 3.336 chuỗi"),
            ("P2. Nhúng 168→64 &\n2 Block S-Mamba", "• Tham số B_t,C_t,Δ_t=f(x_t)\n• Quét chọn lọc 2 chiều O(F)\n• d=64, state=16, 176.513 ts\n• MSE, Warmup 8ep × 5 Seeds"),
            ("Chuỗi dự báo điểm (ŷ_t)", "Linear Head + neo y_{t-1}\nDự báo điểm (MW) trên\nCalib (1.464h) & Test\n(3.336h) — 5 Seeds"),
            ("P3. Hiệu chuẩn\nHour-ACI 90%", "• Ước lượng σ_h 24h (Calib)\n• Cập nhật thích nghi α_t\n  (W=168h, γ=0,005)\n• MPIW hẹp nhất 2.075 MW"),
            ("Dữ liệu Điều độ 24h", "Dự báo điểm ŷ_t (MW)\n+ Dải Hour-ACI 90%\n(Ấn định Dự phòng quay)"),
            ("Iceberg Gold", "fact_ml_day_ahead\n_dispatch\n(→ Metabase Dash 05)")
        ],
        arrows_labels=["Đọc 14 kênh", "Tạo Tensor 3D", "Huấn luyện", "Suy luận ŷ_t", "Hiệu chuẩn", "Tạo dải 90%", "Nạp ngược"]
    )

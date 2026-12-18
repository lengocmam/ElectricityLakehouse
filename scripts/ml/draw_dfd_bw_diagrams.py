import os
import matplotlib.pyplot as plt
import matplotlib.patches as patches
from matplotlib.patches import FancyArrowPatch

OUT_DIR = "data_exports/ml_results"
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


def draw_cylinder(ax, cx, cy, w, h, title, body="", lw=1.8, title_fs=9.2, body_fs=8.0):
    eh = h * 0.20
    body_h = h - eh
    y_bot = cy - body_h / 2
    y_top = cy + body_h / 2

    ax.add_patch(patches.Ellipse((cx, y_bot), w, eh, facecolor="white", edgecolor="none", zorder=2))
    ax.add_patch(patches.Rectangle((cx - w / 2, y_bot), w, body_h, facecolor="white", edgecolor="none", zorder=2))
    ax.add_patch(patches.Arc((cx, y_bot), w, eh, angle=0, theta1=180, theta2=360,
                             edgecolor="black", linewidth=lw, zorder=3))
    ax.plot([cx - w / 2, cx - w / 2], [y_bot, y_top], color="black", linewidth=lw, zorder=3)
    ax.plot([cx + w / 2, cx + w / 2], [y_bot, y_top], color="black", linewidth=lw, zorder=3)
    ax.add_patch(patches.Ellipse((cx, y_top), w, eh, facecolor="#EFEFEF", edgecolor="black", linewidth=lw, zorder=3))

    text_cy = y_bot + (body_h - eh * 0.35) / 2
    if body:
        ax.text(cx, text_cy + body_h * 0.19, title, fontsize=title_fs, fontweight="bold",
                ha="center", va="center", color="black", zorder=4)
        ax.text(cx, text_cy - body_h * 0.16, body, fontsize=body_fs,
                ha="center", va="center", color="#111111", linespacing=1.24, zorder=4)
    else:
        ax.text(cx, text_cy, title, fontsize=title_fs, fontweight="bold",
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


def draw_overall_ml_dfd(filename="dfd_ml_layer_bw.png"):
    fig, ax = plt.subplots(figsize=(13.5, 19.2), dpi=DPI)
    ax.set_xlim(0, 16)
    ax.set_ylim(-2.8, 20.8)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(8.0, 20.3, "SƠ ĐỒ LUỒNG DỮ LIỆU (DATA FLOW DIAGRAM) — TẦNG HỌC MÁY",
            fontsize=14.0, fontweight="bold", ha="center", va="center", color="black")
    ax.text(8.0, 19.75, "Dự báo Phụ tải Hệ thống Điện Ngắn hạn (H = 1h) & Định lượng Bất định Conformal",
            fontsize=10.2, style="italic", ha="center", va="center", color="#222222")

    ax.add_patch(patches.Rectangle((0.5, 18.2), 15.0, 1.15, facecolor="white", edgecolor="black",
                                   linewidth=1.2, linestyle="--", zorder=1))
    ax.text(1.35, 18.78, "CHÚ GIẢI:", fontsize=9.2, fontweight="bold", ha="center", va="center")
    ax.add_patch(patches.Rectangle((2.4, 18.48), 0.95, 0.58, facecolor="white", edgecolor="black", lw=1.5))
    ax.text(3.55, 18.78, "Hình chữ nhật: Dữ liệu (Data)", fontsize=8.8, ha="left", va="center")
    ax.add_patch(patches.Circle((8.0, 18.78), 0.33, facecolor="white", edgecolor="black", lw=1.5))
    ax.text(8.5, 18.78, "Hình tròn: Cách xử lý (Process)", fontsize=8.8, ha="left", va="center")
    eh_l = 0.14
    ax.add_patch(patches.Arc((12.55, 18.54), 0.68, eh_l, theta1=180, theta2=360, ec="black", lw=1.4))
    ax.plot([12.21, 12.21], [18.54, 19.00], color="black", lw=1.4)
    ax.plot([12.89, 12.89], [18.54, 19.00], color="black", lw=1.4)
    ax.add_patch(patches.Ellipse((12.55, 19.00), 0.68, eh_l, fc="#EFEFEF", ec="black", lw=1.4))
    ax.text(13.08, 18.78, "Hình trụ: Nơi lưu trữ", fontsize=8.8, ha="left", va="center")

    y1 = 16.1
    draw_cylinder(ax, 2.2, y1, 3.2, 2.3, "Tầng Gold Lakehouse",
                  "Iceberg + Trino\n(fact_load, fact_weather,\nfact_gen, dim_time)")
    draw_rect(ax, 7.6, y1, 4.3, 2.05, "Dữ liệu chuỗi thời gian thô",
              "25.199 giờ liên tục (34 trường)\n• Phụ tải quốc gia & 3 miền\n• 12 nguồn phát, 7 khí tượng, lịch")
    draw_circle(ax, 13.4, y1, 1.55, "P1. Lọc & Tạo\nđặc trưng",
                "• Loại 12 nguồn phát\n• Lọc |r| > 0,95 & PACF\n• Tạo trễ & biến trượt")
    draw_arrow(ax, 3.8, y1, 5.45, y1, "Truy vấn SQL", ly=y1 + 0.34)
    draw_arrow(ax, 9.75, y1, 11.85, y1, "Đầu vào", ly=y1 + 0.34)

    y2 = 12.6
    draw_cylinder(ax, 13.4, y2, 3.2, 2.25, "Feature Store",
                  "hourly_feature_store.csv\n(16 biến chuẩn &\n43 biến mở rộng)")
    draw_circle(ax, 8.0, y2, 1.60, "P2. Phân hoạch\n& Chuẩn hóa",
                "• 5 đoạn: Train (20.063h)\n  Gap 7d | Calib (1.464h)\n  Gap 7d | Test (3.336h)\n• Fit Scaler trên Train")
    draw_cylinder(ax, 2.2, y2, 3.2, 2.25, "Kho tham số Scaler",
                  "StandardScaler\n(Đóng băng từ tập\nFinal Train)")
    draw_arrow(ax, 13.4, y1 - 1.55, 13.4, y2 + 1.15, "Ghi lưu", lx=14.1)
    draw_arrow(ax, 11.8, y2, 9.6, y2, "Đọc bảng biến", ly=y2 + 0.34)
    draw_arrow(ax, 6.4, y2, 3.8, y2, "Lưu & đóng băng", ly=y2 + 0.34)

    y3 = 9.35
    x_xgb, x_s4d, x_sm = 2.6, 8.0, 13.4
    y_bus1 = 10.62
    ax.plot([8.0, 8.0], [y2 - 1.60, y_bus1], color="black", lw=1.6, zorder=2)
    ax.plot([x_xgb, x_sm], [y_bus1, y_bus1], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, x_xgb, y_bus1, x_xgb, y3 + 0.90)
    draw_arrow(ax, x_s4d, y_bus1, x_s4d, y3 + 0.90)
    draw_arrow(ax, x_sm, y_bus1, x_sm, y3 + 0.90)

    draw_rect(ax, x_xgb, y3, 4.2, 1.80, "Dữ liệu Bảng phẳng 2D",
              "Kích thước: [N × 16 cột]\n13 ngoại sinh + 3 cột trễ\n(t-1, t-2, t-24)")
    draw_rect(ax, x_s4d, y3, 4.3, 1.80, "Tensor chuỗi 3D (Mở rộng)",
              "Kích thước: [N × 24h × 43 kênh]\n14 kênh gốc + 23 trễ\n+ 6 biến thống kê trượt")
    draw_rect(ax, x_sm, y3, 4.2, 1.80, "Tensor chuỗi 3D (Chuẩn)",
              "Kích thước: [N × 24h × 14 kênh]\nPhụ tải + 13 ngoại sinh\n(Không cần tạo cột trễ)")

    y4 = 6.25
    r_mod = 1.48
    draw_circle(ax, x_xgb, y4, r_mod, "P3a. Huấn luyện\nXGBoost",
                "• 500 cây, depth = 6\n• lr = 0,03, sub = 0,8\n• Chạy 5 Seeds")
    draw_circle(ax, x_s4d, y4, r_mod, "P3b. Huấn luyện\nS4D (Linear SSM)",
                "• 2 tầng HiPPO, FFT\n• d_model=32, state=32\n• Smooth L1, 5 Seeds")
    draw_circle(ax, x_sm, y4, r_mod, "P3c. Huấn luyện\nS-Mamba (Selective)",
                "• 2 block quét 2 chiều\n• d_model=32, state=16\n• Smooth L1, 5 Seeds")
    draw_arrow(ax, x_xgb, y3 - 0.90, x_xgb, y4 + r_mod)
    draw_arrow(ax, x_s4d, y3 - 0.90, x_s4d, y4 + r_mod)
    draw_arrow(ax, x_sm, y3 - 0.90, x_sm, y4 + r_mod)

    y5 = 3.55
    draw_rect(ax, 8.0, y5, 7.6, 1.40, "Chuỗi dữ liệu dự báo điểm (ŷ_t)",
              "Tập dự báo điểm của 3 mô hình (XGBoost, S4D, S-Mamba) × 5 Seeds\ntrên tập Hiệu chuẩn Calib (1.464 giờ) và tập Kiểm thử Test (3.336 giờ)")
    y_bus2 = 4.50
    ax.plot([x_xgb, x_sm], [y_bus2, y_bus2], color="black", lw=1.6, zorder=2)
    ax.plot([x_xgb, x_xgb], [y4 - r_mod, y_bus2], color="black", lw=1.6, zorder=2)
    ax.plot([x_s4d, x_s4d], [y4 - r_mod, y_bus2], color="black", lw=1.6, zorder=2)
    ax.plot([x_sm, x_sm], [y4 - r_mod, y_bus2], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, 8.0, y_bus2, 8.0, y5 + 0.70)

    y6 = 0.55
    x_p4, x_p5 = 5.65, 10.35
    r_post = 1.38
    draw_circle(ax, x_p4, y6, r_post, "P4. Đối chuẩn &\nKiểm định",
                "• MAE, RMSE, WAPE, R²\n• Diebold-Mariano (HAC)\n• Block Bootstrap 95%")
    draw_circle(ax, x_p5, y6, r_post, "P5. Hiệu chuẩn\nConformal 90%",
                "• Tính s_i = |y_i - ŷ_i|\n  trên Calib (1.464h)\n• Rút phân vị q_0,90")
    y_bus3 = 2.32
    ax.plot([8.0, 8.0], [y5 - 0.70, y_bus3], color="black", lw=1.6, zorder=2)
    ax.plot([x_p4, x_p5], [y_bus3, y_bus3], color="black", lw=1.6, zorder=2)
    draw_arrow(ax, x_p4, y_bus3, x_p4, y6 + r_post)
    draw_arrow(ax, x_p5, y_bus3, x_p5, y6 + r_post)
    ax.text(6.75, y_bus3 + 0.25, "3 mô hình × 5 Seeds", fontsize=7.9, style="italic", ha="center", va="center")
    ax.text(9.35, y_bus3 + 0.25, "S-Mamba (Calib & Test)", fontsize=7.9, style="italic", ha="center", va="center")

    y7 = -1.80
    draw_rect(ax, x_p4, y7, 3.05, 1.45, "Dữ liệu đối chuẩn AI",
              "Bảng tổng hợp 5 Seeds,\nphần dư & biểu đồ lỗi", title_fs=9.3, body_fs=7.9)
    draw_cylinder(ax, 1.55, y7, 2.75, 1.85, "Kho kết quả AI",
                  "JSON / CSV đối chuẩn\n(Báo cáo thực nghiệm)", title_fs=9.0, body_fs=7.7)
    draw_rect(ax, x_p5, y7, 3.05, 1.45, "Dữ liệu Điều độ",
              "Dự báo ŷ_t + Dải tin cậy\n[ŷ_t ± q] (Dự phòng quay)", title_fs=9.3, body_fs=7.9)
    draw_cylinder(ax, 14.45, y7, 2.75, 1.85, "Iceberg Gold",
                  "fact_ml_day_ahead\n_dispatch (→ Dash 05)", title_fs=9.0, body_fs=7.7)

    draw_arrow(ax, x_p4, y6 - r_post, x_p4, y7 + 0.725)
    draw_arrow(ax, x_p5, y6 - r_post, x_p5, y7 + 0.725)
    draw_arrow(ax, x_p4 - 1.525, y7, 1.55 + 1.375, y7, "Lưu trữ", ly=y7 + 0.30)
    draw_arrow(ax, x_p5 + 1.525, y7, 14.45 - 1.375, y7, "Nạp ngược", ly=y7 + 0.30)

    plt.tight_layout(pad=0.25)
    out_path = os.path.join(OUT_DIR, filename)
    plt.savefig(out_path, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] Đã xuất: {out_path}")


def draw_model_dfd(filename, title, subtitle, nodes, arrows_labels):
    fig, ax = plt.subplots(figsize=(15.5, 9.6), dpi=DPI)
    ax.set_xlim(0, 19.2)
    ax.set_ylim(0, 11.4)
    ax.set_aspect("equal")
    ax.axis("off")
    fig.patch.set_facecolor("white")

    ax.text(9.6, 10.95, title, fontsize=13.5, fontweight="bold", ha="center", va="center", color="black")
    ax.text(9.6, 10.42, subtitle, fontsize=9.8, style="italic", ha="center", va="center", color="#222222")

    ax.add_patch(patches.Rectangle((1.2, 9.15), 16.8, 0.95, facecolor="white", edgecolor="black",
                                   linewidth=1.1, linestyle="--", zorder=1))
    ax.text(2.15, 9.62, "CHÚ GIẢI:", fontsize=9.0, fontweight="bold", ha="center", va="center")
    ax.add_patch(patches.Rectangle((3.3, 9.37), 0.90, 0.50, facecolor="white", edgecolor="black", lw=1.4))
    ax.text(4.4, 9.62, "Hình chữ nhật: Dữ liệu (Data)", fontsize=8.6, ha="left", va="center")
    ax.add_patch(patches.Circle((9.35, 9.62), 0.29, facecolor="white", edgecolor="black", lw=1.4))
    ax.text(9.82, 9.62, "Hình tròn: Cách xử lý (Process)", fontsize=8.6, ha="left", va="center")
    eh_l = 0.12
    ax.add_patch(patches.Arc((14.45, 9.42), 0.64, eh_l, theta1=180, theta2=360, ec="black", lw=1.35))
    ax.plot([14.13, 14.13], [9.42, 9.82], color="black", lw=1.35)
    ax.plot([14.77, 14.77], [9.42, 9.82], color="black", lw=1.35)
    ax.add_patch(patches.Ellipse((14.45, 9.82), 0.64, eh_l, fc="#EFEFEF", ec="black", lw=1.35))
    ax.text(14.95, 9.62, "Hình trụ: Nơi lưu trữ", fontsize=8.6, ha="left", va="center")

    y_top, y_bot = 6.75, 2.15
    x1, x2, x3, x4 = 2.1, 6.75, 11.75, 16.9
    w_cyl, h_cyl = 3.2, 2.25
    r_p1, r_p2, r_p3 = 1.52, 1.68, 1.52
    w_rec, h_rec = 3.9, 1.90

    draw_cylinder(ax, x1, y_top, w_cyl, h_cyl, nodes[0][0], nodes[0][1])
    draw_circle(ax, x2, y_top, r_p1, nodes[1][0], nodes[1][1])
    draw_rect(ax, x3, y_top, w_rec, h_rec, nodes[2][0], nodes[2][1])
    draw_circle(ax, x4, y_top, r_p2, nodes[3][0], nodes[3][1])

    draw_rect(ax, x4, y_bot, 3.85, h_rec, nodes[4][0], nodes[4][1])
    draw_circle(ax, x3, y_bot, r_p3, nodes[5][0], nodes[5][1])
    draw_rect(ax, x2, y_bot, 3.9, h_rec, nodes[6][0], nodes[6][1])
    draw_cylinder(ax, x1, y_bot, w_cyl, h_cyl, nodes[7][0], nodes[7][1])

    draw_arrow(ax, x1 + w_cyl / 2, y_top, x2 - r_p1, y_top, arrows_labels[0], ly=y_top + 0.34)
    draw_arrow(ax, x2 + r_p1, y_top, x3 - w_rec / 2, y_top, arrows_labels[1], ly=y_top + 0.34)
    draw_arrow(ax, x3 + w_rec / 2, y_top, x4 - r_p2, y_top, arrows_labels[2], ly=y_top + 0.34)
    draw_arrow(ax, x4, y_top - r_p2, x4, y_bot + h_rec / 2, arrows_labels[3], lx=x4 + 0.95)
    draw_arrow(ax, x4 - 3.85 / 2, y_bot, x3 + r_p3, y_bot, arrows_labels[4], ly=y_bot + 0.34)
    draw_arrow(ax, x3 - r_p3, y_bot, x2 + 3.9 / 2, y_bot, arrows_labels[5], ly=y_bot + 0.34)
    draw_arrow(ax, x2 - 3.9 / 2, y_bot, x1 + w_cyl / 2, y_bot, arrows_labels[6], ly=y_bot + 0.34)

    plt.tight_layout(pad=0.25)
    out_path = os.path.join(OUT_DIR, filename)
    plt.savefig(out_path, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"[OK] Đã xuất: {out_path}")


if __name__ == "__main__":
    draw_overall_ml_dfd("dfd_ml_layer_bw.png")

    draw_model_dfd(
        filename="dfd_xgboost_bw.png",
        title="SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — MÔ HÌNH XGBOOST (16 BIẾN CHUẨN)",
        subtitle="Cấu trúc Bảng phẳng 2D (Stateless) & Rừng cây quyết định tăng áp Gradient Boosting",
        nodes=[
            ("Feature Store & Scaler", "hourly_feature_store.csv\nStandardScaler đóng băng\ntừ Final Train (20.063h)"),
            ("P1. Trích xuất\nBảng 2D (16 cột)", "• 13 biến ngoại sinh\n• 3 trễ (t-1, t-2, t-24)\n• Cắt 10% đuôi Train\n  làm Val dừng sớm"),
            ("Ma trận Bảng phẳng 2D", "Train: [18.057 × 16]\nVal nội bộ: [2.006 × 16]\nCalib: [1.464 × 16]\nTest: [3.336 × 16]"),
            ("P2. Huấn luyện\nXGBoost (5 Seeds)", "• 500 cây, max_depth=6\n• lr=0,03, sub/col=0,8\n• Early stopping = 30\n• Tối ưu Gradient/Hessian"),
            ("Chuỗi dự báo điểm (ŷ_t)", "Dự báo phụ tải (MW)\ntrên Calib (1.464h)\nvà Test (3.336h)\ncho 5 Seeds độc lập"),
            ("P3. Đánh giá &\nPhân tầng tải", "• Tính MAE, RMSE, WAPE\n• R², Bias (lệch âm)\n• Kiểm tra ngoại suy\n  đỉnh > 55.415 MW"),
            ("Dữ liệu kết quả XGBoost", "Bảng chỉ số 5 Seeds\n(Mean ± Std), chuỗi\nphần dư & sai số đỉnh"),
            ("Kho kết quả AI", "unified_benchmark.json\n& Bảng đối chuẩn 3.3")
        ],
        arrows_labels=["Đọc 16 biến", "Định dạng 2D", "Huấn luyện", "Suy luận ŷ_t", "Đánh giá", "Tổng hợp", "Lưu trữ"]
    )

    draw_model_dfd(
        filename="dfd_s4d_bw.png",
        title="SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — MÔ HÌNH S4D (43 KÊNH MỞ RỘNG)",
        subtitle="Mô hình Không gian Trạng thái Tuyến tính Đường chéo (Linear Time-Invariant SSM)",
        nodes=[
            ("Feature Store & Scaler", "hourly_feature_store.csv\nStandardScaler đóng băng\ntheo từng kênh độc lập"),
            ("P1. Tạo cửa sổ\ntrượt 24h (43k)", "• 14 kênh vật lý gốc\n• 23 trễ (lag2..lag24)\n• 6 biến trượt (6/12/24h)\n• Cắt cửa sổ L = 24h"),
            ("Tensor chuỗi 3D Mở rộng", "Kích thước [N × 24h × 43]\nTrain: 20.039 chuỗi\nCalib: 1.464 chuỗi\nTest: 3.336 chuỗi"),
            ("P2. Chiếu 43→32 &\n2 Tầng S4D (LTI)", "• Linear Proj (lọc FIR)\n• d_model=32, state=32\n• HiPPO, ZOH, FFT O(LlogL)\n• Smooth L1, 8 ep × 5 Seeds"),
            ("Chuỗi dự báo điểm (ŷ_t)", "Linear Head (32 → 1)\nPhục hồi đơn vị MW\ntrên Calib (1.464h)\nvà Test (3.336h)"),
            ("P3. Đối chuẩn &\nKiểm định DM", "• Tính MAE, RMSE, WAPE\n• So sánh 43 vs 14 kênh\n• Diebold-Mariano (HAC)\n• Phân tích tải đỉnh"),
            ("Dữ liệu kết quả S4D", "Chỉ số 5 Seeds (Mean±Std)\n& Kết quả Ablation\n(MAE thấp nhất toàn cục)"),
            ("Kho kết quả AI", "unified_benchmark.json\n& ablation_16_vs_43.csv")
        ],
        arrows_labels=["Đọc 43 kênh", "Tạo Tensor 3D", "Huấn luyện", "Suy luận ŷ_t", "Đánh giá", "Tổng hợp", "Lưu trữ"]
    )

    draw_model_dfd(
        filename="dfd_smamba_bw.png",
        title="SƠ ĐỒ LUỒNG DỮ LIỆU (DFD) — MÔ HÌNH S-MAMBA & CONFORMAL PREDICTION",
        subtitle="Không gian Trạng thái Chọn lọc 2 chiều (14 kênh chuẩn) kết hợp Định lượng Dự phòng quay",
        nodes=[
            ("Feature Store & Scaler", "hourly_feature_store.csv\n(Chỉ lấy 14 biến gốc)\nStandardScaler đóng băng"),
            ("P1. Tạo cửa sổ\ntrượt 24h (14k)", "• 1 kênh Phụ tải (24h)\n• 13 kênh Ngoại sinh\n• KHÔNG tạo trễ/trượt\n• Cắt cửa sổ L = 24h"),
            ("Tensor chuỗi 3D Chuẩn", "Kích thước [N × 24h × 14]\nTrain: 20.039 chuỗi\nCalib: 1.464 chuỗi\nTest: 3.336 chuỗi"),
            ("P2. Chiếu 14→32 &\n2 Block S-Mamba", "• Tham số B_t,C_t,Δ_t=f(x_t)\n• Quét chọn lọc 2 chiều O(L)\n• d_model=32, state=16\n• Smooth L1, 5 ep × 5 Seeds"),
            ("Chuỗi dự báo điểm (ŷ_t)", "Linear Head (32 → 1)\nDự báo điểm (MW) trên\nCalib (1.464h) & Test\n(3.336h) — 5 Seeds"),
            ("P3. Hiệu chuẩn\nConformal 90%", "• Tính s_i = |y_i - ŷ_i|\n  trên Calib (1.464h)\n• Rút phân vị q_0,90\n• Kiểm tra độ phủ Test"),
            ("Dữ liệu Điều độ 24h", "Dự báo điểm ŷ_t (MW)\n+ Dải tin cậy [ŷ_t ± q]\n(Ấn định Dự phòng quay)"),
            ("Iceberg Gold", "fact_ml_day_ahead\n_dispatch\n(→ Metabase Dash 05)")
        ],
        arrows_labels=["Đọc 14 kênh", "Tạo Tensor 3D", "Huấn luyện", "Suy luận ŷ_t", "Hiệu chuẩn", "Tạo dải 90%", "Nạp ngược"]
    )

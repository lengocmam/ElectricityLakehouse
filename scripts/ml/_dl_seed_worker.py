import os, sys, time, math, json
os.environ["KMP_DUPLICATE_LIB_OK"] = "TRUE"
import torch
import torch.nn as nn
torch.set_num_threads(4)

import numpy as np
sys.path.insert(0, os.path.abspath("s4_3thuat_toan/code"))
from models import SMamba, iTransformer


def eval_batched(model, X_tensor, fut_tensor=None, batch_size=256):
    model.eval()
    preds = []
    with torch.no_grad():
        for b in range(0, len(X_tensor), batch_size):
            xb = X_tensor[b : b + batch_size]
            if fut_tensor is not None:
                preds.append(model(xb, fut_tensor[b : b + batch_size]))
            else:
                preds.append(model(xb))
    return torch.cat(preds, dim=0).cpu().numpy().flatten()


def main():
    cfg_path = sys.argv[1]
    with open(cfg_path, encoding="utf-8") as f:
        cfg = json.load(f)

    data = np.load(cfg["data_npz"])
    X_tr = torch.tensor(data["X_tr"], dtype=torch.float32)
    y_tr = torch.tensor(data["y_tr"], dtype=torch.float32)
    X_te = torch.tensor(data["X_te"], dtype=torch.float32)
    X_cal = torch.tensor(data["X_cal"], dtype=torch.float32) if "X_cal" in data else None
    fut_tr = torch.tensor(data["fut_tr"], dtype=torch.float32) if "fut_tr" in data else None
    fut_te_true = torch.tensor(data["fut_te_true"], dtype=torch.float32) if "fut_te_true" in data else None
    fut_te_hat = torch.tensor(data["fut_te_hat"], dtype=torch.float32) if "fut_te_hat" in data else None

    seed = int(cfg["seed"])
    torch.manual_seed(seed)
    np.random.seed(seed)

    arch = cfg["arch"]
    n_feat = int(cfg["n_feat"])
    L = int(cfg["lookback"])
    d_model = int(cfg["d_model"])
    n_layers = int(cfg["n_layers"])
    n_future = int(cfg.get("n_future", 0))
    anchor = cfg.get("anchor", "last")

    if arch == "itransformer":
        model = iTransformer(
            n_feat=n_feat, lookback=L, horizon=1, d_model=d_model, n_layers=n_layers,
            n_heads=int(cfg.get("n_heads", 4)), dropout=float(cfg.get("dropout", 0.1)),
            n_future=n_future, anchor=anchor, norm_first=bool(cfg.get("norm_first", True)),
        )
    else:
        model = SMamba(
            n_feat=n_feat, lookback=L, horizon=1, d_model=d_model, n_layers=n_layers,
            d_state=int(cfg.get("d_state", 16)), dropout=float(cfg.get("dropout", 0.1)),
            n_future=n_future, anchor=anchor,
        )

    loss_name = cfg["loss"]
    loss_fn = nn.L1Loss() if loss_name == "L1" else (nn.HuberLoss(delta=1.0) if loss_name == "Huber" else nn.MSELoss())
    epochs = int(cfg["epochs"])
    lr = float(cfg["lr"])
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)

    def lr_lambda(ep):
        if ep == 0:
            return 0.3
        return 0.5 * (1.0 + math.cos(math.pi * ep / max(epochs, 1)))

    sched = torch.optim.lr_scheduler.LambdaLR(opt, lr_lambda)

    t0 = time.perf_counter()
    n = len(X_tr)
    for _ in range(epochs):
        model.train()
        perm = torch.randperm(n)
        for b in range(0, n, 256):
            idx = perm[b : b + 256]
            opt.zero_grad()
            out = model(X_tr[idx], fut_tr[idx]) if (n_future > 0 and fut_tr is not None) else model(X_tr[idx])
            loss = loss_fn(out, y_tr[idx])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        sched.step()
    dt = time.perf_counter() - t0

    out_dict = {"train_time_sec": np.array([dt], dtype=np.float64)}
    if n_future > 0 and fut_te_true is not None:
        out_dict["pred_te_oracle"] = eval_batched(model, X_te, fut_te_true)
        out_dict["pred_te_twostage"] = eval_batched(model, X_te, fut_te_hat)
    else:
        out_dict["pred_te"] = eval_batched(model, X_te, None)
        if X_cal is not None:
            out_dict["pred_cal"] = eval_batched(model, X_cal, None)

    np.savez(cfg["out_npz"], **out_dict)


if __name__ == "__main__":
    main()

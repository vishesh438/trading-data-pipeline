import json
from pathlib import Path

import pandas as pd


DATA_DIR = Path("data")
LOG_DIR = DATA_DIR / "logs"
PRICES_DIR = DATA_DIR / "market_prices"
SKUS_DIR = DATA_DIR / "skus"
OUT_DIR = Path("outputs")


def read_logs_from_dir(log_dir):
    # Extrating all log files
    files = sorted(log_dir.glob("log_*.txt"))

    rows = []
    incomplete_line = None  # buffer for split lines across files
    
    for fp in files:
        with fp.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.rstrip("\n")
                if not line.strip():
                    continue

                # if we have an incomplete line from previous file, combine it
                if incomplete_line is not None:
                    line = incomplete_line + line
                    incomplete_line = None

                # split on pipe, but only first 3 times in case details has pipes in it
                parts = [p.strip() for p in line.split("|", 3)]
                
                # check if we have all 4 parts
                if len(parts) >= 4:
                    rows.append(parts[:4])
                elif len(parts) == 3:
                    # might be incomplete - check if first part is a timestamp
                    try:
                        pd.to_datetime(parts[0])
                        # valid timestamp, so this line is incomplete
                        # save it for next iteration
                        incomplete_line = line
                    except:
                        # not a valid timestamp, skip malformed line
                        continue
                else:
                    # less than 3 parts, probably malformed
                    continue

    # handle any remaining incomplete line at the very end
    if incomplete_line is not None:
        parts = [p.strip() for p in incomplete_line.split("|", 3)]
        while len(parts) < 4:
            parts.append(None)
        rows.append(parts[:4])

    logs = pd.DataFrame(rows, columns=["timestamp", "message_type", "trace_id", "details"])

    logs["timestamp"] = pd.to_datetime(logs["timestamp"], errors="coerce")
    logs = logs.dropna(subset=["timestamp", "message_type", "trace_id"])

    logs["message_type"] = logs["message_type"].astype(str).str.strip().str.upper()
    logs["trace_id"] = logs["trace_id"].astype(str).str.strip()
    logs["details"] = logs["details"].astype(str)

    return logs


def read_skus(skus_dir):
    # handles both single skus.json or multiple json files
    json_files = sorted(skus_dir.glob("*.json"))
    if not json_files:
        raise FileNotFoundError(f"No .json files found in {skus_dir}")

    all_objs = []
    for fp in json_files:
        obj = json.loads(fp.read_text())

        if isinstance(obj, list):
            all_objs.extend(obj)
        else:
            all_objs.append(obj)

    rows = []
    for obj in all_objs:
        rows.append(
            {
                "sku_code": obj.get("code"),
                "sku_id": obj.get("id"),
                "product_category": (obj.get("product_category") or {}).get("name"),
                "region_name": (obj.get("region") or {}).get("name"),
                "country_name": ((obj.get("region") or {}).get("country") or {}).get("name"),
                "brand_name": (obj.get("brand") or {}).get("name"),
            }
        )

    df = pd.DataFrame(rows).dropna(subset=["sku_code"])
    df["sku_code"] = df["sku_code"].astype(str)
    return df


def read_prices_from_dir(prices_dir):
    files = sorted(prices_dir.glob("market_prices_*.parquet"))
    if not files:
        raise FileNotFoundError(f"No market_prices_*.parquet files found in {prices_dir}")

    frames = [pd.read_parquet(fp) for fp in files]
    prices = pd.concat(frames, ignore_index=True)

    prices["timestamp"] = pd.to_datetime(prices["timestamp"], utc=True, errors="coerce")
    prices["quote_id"] = prices["quote_id"].astype(str)
    prices["price_usd"] = pd.to_numeric(prices["price_usd"], errors="coerce")

    # extract sku from quote_id
    # if quote_id includes timestamp suffix (e.g., WINE-LAF-004-1577664000000), extract SKU part
    # if quote_id is just the SKU (e.g., WINE-LAF-004), use as-is
    if prices["quote_id"].str.contains("-\d{13}$", regex=True).any():
        # has timestamp suffix, extract SKU part
        prices["sku_code"] = prices["quote_id"].str.rsplit("-", n=1).str[0]
    else:
        # quote_id is the SKU
        prices["sku_code"] = prices["quote_id"]

    prices = prices.dropna(subset=["timestamp", "quote_id", "price_usd", "sku_code"])
    prices = prices.sort_values(["sku_code", "timestamp"])
    return prices


def build_orders(logs):
    # pull out order info from logs
    orders = logs[logs["message_type"].eq("ORDER")].copy()

    parts = orders["details"].str.split(r"\s+", expand=True)
    orders["side"] = parts[0].str.lower()
    orders["sku_code"] = parts[1]
    orders["qty"] = pd.to_numeric(parts[2], errors="coerce")
    orders = orders.rename(columns={"timestamp": "order_ts"})

    # match up with results to get status
    results = logs[logs["message_type"].eq("RESULT")].copy()
    results["status"] = (
        results["details"].str.split(r"\s*\|\s*", expand=True)[0].str.strip().str.upper()
    )

    out = orders.merge(
        results[["trace_id", "status"]],
        on="trace_id",
        how="left",
        validate="one_to_one",
    )

    out = out.dropna(subset=["side", "sku_code", "qty"])
    out["status"] = out["status"].fillna("UNKNOWN")
    out["sku_code"] = out["sku_code"].astype(str)
    return out


def asof_price_join(orders, prices):
    # merge orders with market prices (using asof to get price at order time)
    o = orders.copy()
    o["order_ts_utc"] = pd.to_datetime(o["order_ts"], utc=True)
    o["order_ts_utc"] = o["order_ts_utc"].astype("datetime64[ns, UTC]")

    out = []
    o = o.sort_values("order_ts_utc")

    for sku, og in o.groupby("sku_code", sort=False):
        pg = prices[prices["sku_code"].eq(sku)]
        if pg.empty:
            og["market_price_usd"] = pd.NA
            out.append(og)
            continue

        pg = pg.sort_values("timestamp")
        pg["price_ts"] = pg["timestamp"].astype("datetime64[ns, UTC]")

        joined = pd.merge_asof(
            og.sort_values("order_ts_utc"),
            pg[["price_ts", "price_usd"]],
            left_on="order_ts_utc",
            right_on="price_ts",
            direction="backward",
            allow_exact_matches=True,
        ).rename(columns={"price_usd": "market_price_usd"})

        out.append(joined)

    priced = pd.concat(out, ignore_index=True)
    priced["units_transacted"] = priced["qty"].abs()
    priced["transaction_value_usd"] = priced["units_transacted"] * priced["market_price_usd"]
    return priced


def fifo_profit(priced_orders):
    # calculate profit for sells using FIFO inventory costing
    df = priced_orders.sort_values("order_ts_utc").copy()
    
    # track inventory lots for each SKU
    # each lot is a dict with qty_remaining and unit_cost
    inventory = {}

    fifo_cogs = []
    profit = []

    for r in df.itertuples(index=False):
        sku = r.sku_code
        side = r.side
        qty = float(r.qty)
        status = (r.status or "").upper()
        px = r.market_price_usd

        if status != "COMPLETED" or pd.isna(px):
            fifo_cogs.append(pd.NA)
            profit.append(pd.NA)
            continue

        if sku not in inventory:
            inventory[sku] = []

        if side == "buy":
            # add to inventory
            inventory[sku].append({"qty_remaining": qty, "unit_cost": float(px)})
            fifo_cogs.append(0.0)
            profit.append(0.0)
            continue

        if side == "sell":
            sell_qty = qty
            remaining = sell_qty
            revenue = sell_qty * float(px)

            cogs_val = 0.0
            lots = inventory[sku]

            # consume from oldest lots first (FIFO)
            while remaining > 0 and lots:
                lot = lots[0]
                take = min(lot["qty_remaining"], remaining)
                cogs_val += take * lot["unit_cost"]
                lot["qty_remaining"] -= take
                remaining -= take
                if lot["qty_remaining"] <= 1e-9:
                    lots.pop(0)

            # not enough inventory? This shouldn't happen for completed orders but just in case
            if remaining > 0:
                fifo_cogs.append(pd.NA)
                profit.append(pd.NA)
            else:
                fifo_cogs.append(cogs_val)
                profit.append(revenue - cogs_val)
            continue

        fifo_cogs.append(pd.NA)
        profit.append(pd.NA)

    df["fifo_cogs_usd"] = fifo_cogs
    df["profit_usd"] = profit
    return df


def q1_top_region_per_sku(df):
    # find top region by volume for each sku, quarterly and yearly
    completed = df[df["status"].eq("COMPLETED")].copy()
    completed["year"] = completed["order_ts_utc"].dt.year
    completed["quarter"] = completed["order_ts_utc"].dt.to_period("Q").astype(str)

    # quarterly
    by_q = (
        completed.groupby(["sku_code", "year", "quarter", "region_name"], dropna=False)["units_transacted"]
        .sum()
        .reset_index(name="units")
    )
    by_q["rank"] = by_q.groupby(["sku_code", "year", "quarter"])["units"].rank(method="first", ascending=False)
    top_q = by_q[by_q["rank"].eq(1)].drop(columns=["rank"]).sort_values(["sku_code", "year", "quarter"])

    # yearly
    by_y = (
        completed.groupby(["sku_code", "year", "region_name"], dropna=False)["units_transacted"]
        .sum()
        .reset_index(name="units")
    )
    by_y["rank"] = by_y.groupby(["sku_code", "year"])["units"].rank(method="first", ascending=False)
    top_y = by_y[by_y["rank"].eq(1)].drop(columns=["rank"]).sort_values(["sku_code", "year"])

    return top_q, top_y


def q2_top2_brands_first21w_2024(df):
    # top 2 brands by profit in first 21 weeks of 2024
    # 21 weeks = 147 days from Jan 1
    start = pd.Timestamp("2024-01-01", tz="UTC")
    end = pd.Timestamp("2024-05-27 23:59:59", tz="UTC")  # May 27 = 147 days

    sells = df[
        (df["status"].eq("COMPLETED"))
        & (df["side"].eq("sell"))
        & (df["order_ts_utc"].between(start, end))
        & (~df["profit_usd"].isna())
    ].copy()

    return (
        sells.groupby("brand_name", dropna=False)["profit_usd"]
        .sum()
        .reset_index()
        .sort_values("profit_usd", ascending=False)
        .head(2)
    )


def main():
    OUT_DIR.mkdir(exist_ok=True)
    (OUT_DIR / "intermediate").mkdir(exist_ok=True)
    (OUT_DIR / "answers").mkdir(exist_ok=True)
    (OUT_DIR / "marts").mkdir(exist_ok=True)

    print("Starting pipeline...")

    logs = read_logs_from_dir(LOG_DIR)
    print(f"Loaded {len(logs)} log entries")

    orders = build_orders(logs)
    print(f"Parsed {len(orders)} orders")

    skus = read_skus(SKUS_DIR)
    prices = read_prices_from_dir(PRICES_DIR)
    print(f"Loaded {len(prices)} market price quotes")

    orders_enriched = orders.merge(skus, on="sku_code", how="left")

    priced = asof_price_join(orders_enriched, prices)
    fact = fifo_profit(priced)

    orders_enriched.to_csv(OUT_DIR / "intermediate" / "orders_parsed.csv", index=False)
    priced.to_csv(OUT_DIR / "intermediate" / "orders_priced.csv", index=False)
    fact.to_parquet(OUT_DIR / "marts" / "fact_transactions.parquet", index=False)

    top_q, top_y = q1_top_region_per_sku(fact)
    top_q.to_csv(OUT_DIR / "answers" / "q1_top_region_by_quarter.csv", index=False)
    top_y.to_csv(OUT_DIR / "answers" / "q1_top_region_by_year.csv", index=False)

    top2 = q2_top2_brands_first21w_2024(fact)
    top2.to_csv(OUT_DIR / "answers" / "q2_top2_brands_profit_first21w_2024.csv", index=False)

    print("\nPipeline completed.")
    print("Summary:")
    print(f"  Total orders: {len(orders)}")
    print(f"  Completed orders: {len(fact[fact['status'] == 'COMPLETED'])}")
    print(f"  Orders with profit: {fact['profit_usd'].notna().sum()}")


if __name__ == "__main__":
    main()

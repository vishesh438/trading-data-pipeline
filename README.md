# Wine & Spirits Trading Data Pipeline

This project processes trading logs, SKU data, and market prices to build a transaction fact table and answer business questions about regional performance and brand profitability.

## What It Does

The pipeline reads raw log files, parses order information, enriches it with SKU metadata and market prices, calculates FIFO-based profit for sell transactions, and outputs analysis results.

## Data Sources

The script expects the following directory structure:

```
data/
├── logs/              # log_*.txt files with order and result messages
├── market_prices/     # market_prices_*.parquet files with price quotes
└── skus/              # *.json files with SKU metadata
```

### Log Files Format

Each log line has 4 pipe-separated fields:
- Timestamp
- Message type (ORDER or RESULT)
- Trace ID (links orders to their results)
- Details (varies by message type)

Example:
```
2024-01-15 10:30:00 | ORDER | abc123 | buy WINE-LAF-004 100
2024-01-15 10:30:01 | RESULT | abc123 | COMPLETED | execution_details
```

**Note:** Some log lines may be split across files (incomplete at end of one file, continues in next file). The code handles this by buffering incomplete lines and combining them.

### Market Prices

Parquet files with columns:
- `timestamp` - when the price quote was recorded
- `quote_id` - SKU code (may include timestamp suffix)
- `price_usd` - market price in USD

### SKU Data

JSON files (either one big array or multiple individual files) with SKU details like brand, region, country, and product category.

## Pipeline Steps

### 1. Read and Parse Logs

Reads all log files and splits them into structured dataframe. Handles cases where:
- The details field contains pipe characters
- Log entries are split across file boundaries

### 2. Build Orders Table

Extracts order information (side, SKU, quantity) from ORDER messages and matches them with RESULT messages to get completion status.

### 3. Enrich with SKU Data

Merges order data with SKU metadata to add brand, region, and category information.

### 4. Price Lookup (asof join)

For each order, finds the most recent market price at the time the order was placed. Uses pandas `merge_asof` with backward direction to get the last known price before or at order time.

This is done per SKU group to improve performance.

### 5. FIFO Profit Calculation

Calculates profit for sell orders using First-In-First-Out inventory accounting:

- **Buy orders**: Add to inventory at purchase price (profit = 0)
- **Sell orders**: Take from oldest inventory first, calculate COGS, then profit = revenue - COGS

For FIFO, I track inventory using a dictionary where each SKU has a list of purchase lots. Each lot stores the remaining quantity and the unit cost. When selling, I consume from the front of the list (oldest first).

Only completed orders with valid prices get profit calculations.

### 6. Analysis Queries

**Q1: Top Region by Volume**

For each SKU, finds the region with highest transaction volume (quarterly and yearly).

**Q2: Top 2 Brands by Profit**

Identifies the 2 most profitable brands based on completed sell transactions in the first 21 weeks of 2024 (Jan 1 - May 27).

## Output Files

The pipeline creates three types of outputs:

```
outputs/
├── intermediate/
│   ├── orders_parsed.csv          # parsed orders with SKU enrichment
│   └── orders_priced.csv          # orders with market prices
├── marts/
│   └── fact_transactions.parquet  # final fact table with FIFO profit
└── answers/
    ├── q1_top_region_by_quarter.csv
    ├── q1_top_region_by_year.csv
    └── q2_top2_brands_profit_first21w_2024.csv
```

## Running the Pipeline

Install dependencies:

```bash
pip install -r requirements.txt
```

Then run:

```bash
python solution.py
```

The script will create the `outputs` directory if it doesn't exist and populate it with all the results.

## Key Implementation Details

- **Timestamp handling**: All timestamps are converted to UTC for consistency
- **Data quality**: Drops rows with missing critical fields (timestamp, trace_id, prices, etc.)
- **Price coverage**: Prints out what percentage of orders got matched with market prices
- **FIFO edge cases**: Handles insufficient inventory by marking those sells as NA for profit (though this shouldn't happen for COMPLETED orders in clean data)
- **Split log entries**: Buffers incomplete lines at file boundaries to handle entries split across files

## Assumptions Made

1. **Time zones**: Log timestamps don't specify timezone, so I treat them as UTC
2. **Failed orders**: Orders with status "FAILED" don't affect inventory or profit
3. **Missing prices**: If no market price found for an order, price-dependent fields are marked as NA
4. **Quote ID format**: The code detects whether quote_id includes a timestamp suffix and extracts SKU accordingly
5. **FIFO per SKU**: Inventory is tracked separately for each SKU

## Design Decisions

**Why asof join per SKU?**
Doing the merge_asof for each SKU separately is more efficient than one big join, and ensures we only look at relevant prices.

**Why dictionaries for inventory lots?**
Simple and clear - each lot just needs qty_remaining and unit_cost. Easy to pop from the front for FIFO.

**Why separate intermediate outputs?**
Makes debugging easier and lets analysts verify transformations at each step.

**Why parquet for final fact table?**
More efficient storage than CSV, and it's what BI tools commonly use.

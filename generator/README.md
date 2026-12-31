# Synthetic Data Generator

This directory holds the research, the presets and the generator for synthetic data. The `datagen` command loads 12 months of synthetic OLTP history (customers, orders, payments, shipments, returns, reviews, carts, wishlists, POS sales and the inventory ledger) into the D&K PostgreSQL database.

```text
generator/
├── pyproject.toml         workspace package `data-generator`, command `datagen`
├── src/datagen/
│   ├── cli.py             generate, verify, reset
│   ├── presets.py         typed, validated preset YAML
│   ├── randomness.py      one random stream per batch, derived from the seed
│   ├── distributions.py   closed-form expectations shared by generate and verify
│   ├── postgres.py        OLTP database I/O (schema check, COPY, constraints, sequences)
│   ├── oltp/              one module per group of tables; run.py orchestrates a run
│   └── verify/            ledger.py, rules.py, report.py
└── oltp/
    ├── configs/     100k.yml, 1m.yml, 10m.yml, 50m.yml   purchase-behavior presets
    └── notebooks/   purchase_behavior_eda.ipynb
```

Behavior blocks carry `source` provenance labels: `measured` (measured in the notebook), `transfer` (measured on a foreign source and applied to a Vietnamese fashion shop as an assumption) or `assumption` (scenario parameter without data).

## OLTP presets

| Preset | Buying customers | Products | Expected online orders (12 months) |
|---|---|---|---|
| `100k.yml` | 26,000 | 200 | ≈ 100,000 |
| `1m.yml` | 260,000 | 500 | ≈ 1,000,000 |
| `10m.yml` | 2,600,000 | 1,000 | ≈ 10,000,000 |
| `50m.yml` | 13,000,000 | 2,000 | ≈ 50,000,000 |

Preset names describe approximate online-order scale. POS adds orders to that total. Expected online orders are buying customers × 3.846 for 12 months of history under the log-series model. Changing `history_months` changes that factor. The four presets share behavior rules and differ in `scenario_id` and `scale`.

Rules measured in [purchase_behavior_eda.ipynb](oltp/notebooks/purchase_behavior_eda.ipynb) (H&M online 2019, Olist 2017):

| Rule | Behavior | Parameter |
|---|---|---|
| R01 | Orders per customer: log-series, θ = T/(α+T) | α = 0.1141 years |
| R02 | Gap between orders: exponential, mean T(1 − c/k)/(k+1) | c = 0.518 |
| R03 | Product demand: LogNormal(0, σ) × category multiplier | σ = 1.35 |
| R04 | Basket: geometric products per order; variant/quantity tables | p = 0.296 |
| R05 | Sale days ×6.39, three days after ×2.6; flat weekdays; Olist hour profiles | — |
| R06 | Review stars by delivery lateness (Olist table) | — |
| R07 | Delivery time: the carrier picks a parcel handed over before 10:30 (local) up the same day, otherwise the next day, then delivers in a number of days drawn evenly from the zone of the receiving city (section 7.2, GHTK Express price list from 10 November 2026) | TP.HCM 1–2, Bình Dương/Cần Thơ 2–4, Hà Nội 3–4, Đà Nẵng/Hải Phòng 4–6 days |

Section 7 lists scenario assumptions (COD, cancellations, returns, coupons, Tết) and section 7.1 cross-checks them against public Vietnamese figures; those figures are not used for calibration. Section 7.2 takes the delivery time per zone (R07) from the carrier's published table, cross-checked with GHN.

Scenario assumptions include `scale.stores` (3 / 5 / 20 / 50 stores), `locations` (cities, customer and store shares, shipping addresses, delivery zones from the central warehouse in TP.HCM), `pos` (order volume, walk-in rate, payment methods, opening hours, staff) and operating ranges in `policies`.

## Running the OLTP generator

The generator needs only PostgreSQL with the schema from `database/schema.sql` and the category seed (`make seed`; see [docs/SETUP.md](../docs/SETUP.md)). It generates its own products, stores and locations while reusing seeded category IDs. It reads the connection from `GENERATOR_DATABASE_URL` in `.env`; `.env.example` derives it from the source database owner.

```bash
make generate PRESET=100k
make generate-verify PRESET=100k
```

- `generate` is a one-time history load. It checks the live schema against its own column list, refuses to run when synthetic rows or API-created orders already exist, and loads batch by batch with `COPY`, all in one transaction. Before the first batch it drops the foreign keys, unique constraints and secondary indexes of the loaded tables (primary keys, CHECK and NOT NULL stay) and rebuilds them from the live catalog after the last one. A load/rebuild failure rolls back the history transaction: inserted history rows are removed and dropped indexes/constraints are restored. Post-commit `ANALYZE` is separate. The rolled-back rows still take disk space, though (tens of GB for `10m`), so before rerunning run `datagen reset --yes` and `make seed`; the error message says so too. Dropping/rebuilding objects takes table locks until commit, so affected API, Streamlit and source-reader operations can wait; lock acquisition has a 10-second timeout. Customers and orders carry `data_origin = 'synthetic'` and `generation_run_id = <scenario_id>:<seed>`; those columns do not exist on every source table. The same preset, seed and initial database state give deterministic generated data. Sequences are synchronized before commit; `ANALYZE` runs after the history transaction commits.
- `verify` only reads. It prints expected value, measured value, tolerance and verdict for each check and exits non-zero when a check fails.
- `reset --yes` truncates all 28 source tables, including the seed, so run `make seed` again afterwards. It refuses when the database holds orders created through the API (`data_origin = 'manual'`).

History ends at `anchor_time`; orders created shortly before it are still in flight (paid, confirmed, shipping). POS orders are completed at the counter. Stock for a month is received and transferred to stores before that month starts, so no running balance goes negative.

### Verify checks

Tolerances live in one table, `verify/report.py`. "Old" orders are online orders created more than 45 days before the anchor, old enough that every event has happened.

| Check | Expected |
|---|---|
| `ledger.central_balance_mismatches`, `ledger.store_balance_mismatches` | every balance = `opening_on_hand` + sum of its ledger rows |
| `ledger.negative_running_balances` | no (variant, location) ever below zero over time |
| `ledger.rows_without_required_document` | every ledger row names the right order, receipt, return or transfer code |
| `r01.orders_per_buyer`, `r01.single_order_share` | log-series mean and P(1 order) |
| `r02.mean_gap_days_two_orders` | T(1 − c/2)/3 for customers with exactly two orders |
| `r03.top_decile_unit_share` | share of units sold by the top 10% of products under LogNormal(0, σ) |
| `r04.products_per_order` | 1/p |
| `r05.sale_day_ratio` | mean orders on sale days ÷ median daily orders = sale-day multiplier |
| `outcome.cod_share`, `outcome.cancellation_rate`, `outcome.cod_failure_rate`, `outcome.return_rate`, `outcome.exchange_share` | the `outcomes` rates |
| `coupon.usage_rate` | `coupons.usage_rate` on eligible ordinary-day orders |
| `r06.review_write_rate`, `r06.on_time_five_star_share` | review rate; five-star share of on-time deliveries |
| `pos.orders_per_online_order`, `pos.walk_in_rate`, `pos.cash_share` | the `pos` block |
| `location.largest_city_customer_share` | largest `locations.cities` share |

### Previously recorded measured runs

The `100k` demo run on 22 November 2026 generated 101,730 online and 15,260 POS orders. `verify` passed 20 of 22 checks, including all four inventory-ledger checks. Product concentration was 60.88% against 52.73% expected with an 8 percentage point tolerance, and the sale-day ratio was 7.226 against 6.390 expected with a 12% relative tolerance.

The historical benchmarks below used a local PostgreSQL 16.8 with the Compose defaults, 8 cores and 15 GB RAM. Benchmark results are available for `1m` and `10m`. `50m` is a configured preset.

| Preset | Result | Wall time | Peak memory | Rows |
|---|---|---|---|---|
| `1m` | `verify` 22/22 pass | 210 s (≈ 3.5 min), of which rebuilding 115 indexes and 55 foreign keys takes 73 s; `verify` 26 s | 1.8 GB | 286,016 customers, 1,147,317 orders, 4,218,889 order items, 4,929,285 ledger rows; database 6.9 GB |
| `10m` | `verify` 22/22 pass | 3,651 s (≈ 61 min): loading 20 min, rebuilding 115 indexes 27 min and 55 foreign keys 5.5 min; `verify` 16 min | 2.0 GB | 2,860,061 customers, 11,495,069 orders, 42,338,226 order items, 49,073,756 ledger rows; database 67 GB |

Without indexes during the load, equal-sized online batches (≈ 3.9 million rows) load in 10–20 s each and no longer slow down as the tables grow. With every index in place, the same batches took 77 s at first and 184 s by the sixth, the whole `1m` run took 1,126 s, and `10m` was stopped after 10 of 58 online batches because its projection passed 11 hours.

## Running the notebook

```bash
uv sync --locked --group eda
uv run --locked --group eda jupyter nbconvert --to notebook --execute --inplace \
  generator/oltp/notebooks/purchase_behavior_eda.ipynb
```

Or open the notebook in VS Code with the repository `.venv/bin/python` kernel. It requires no services, locates the repository root through `.git` and reads CSVs from `data/generator/eda/raw/`.

## Sources

- [H&M](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations/data): `data/generator/eda/raw/hm/transactions_train.csv` and `articles.csv`. The original download requires Kaggle authentication and the competition terms. The local copy comes from the mirror [einrafh/hnm-fashion-recommendations-data](https://huggingface.co/datasets/einrafh/hnm-fashion-recommendations-data/tree/acde210b0090be673abdba5f989c48925c856f78) pinned at commit `acde210b`; sizes and SHA-256 were checked against its Git LFS pointers.
- [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), CC BY-NC-SA 4.0: CSV files under `data/generator/eda/raw/olist/`.

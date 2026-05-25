# Databricks notebook source
# MAGIC %md
# MAGIC # Workshop Data Generator — Crystal Genie Code Workshop
# MAGIC
# MAGIC Generates 5 synthetic Crystal-themed tables (textile / apparel / retail) in `workshop.gold`.
# MAGIC Includes intentional data quality issues for the Governance track.
# MAGIC
# MAGIC **Idempotent** — safe to re-run. Uses `CREATE OR REPLACE TABLE`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CATALOG = "workshop"
SCHEMA = "gold"

# Crystal's LATAM retail footprint. Codes follow Crystal's market segmentation.
# Crystal operates 8 plants + 3 DCs + 270+ stores in 11 LATAM countries through brands:
# Punto Blanco, Gef, Baby Fresh, Galax, Casino, and franchise Parfois.
MARKETS = {
    "COL": {"region": "Colombia", "stations": 18, "cities": [
        ("BOG", "Bogotá", "Colombia"), ("MED", "Medellín", "Colombia"), ("CLO", "Cali", "Colombia"),
        ("CTG", "Cartagena", "Colombia"), ("BAQ", "Barranquilla", "Colombia"), ("SMR", "Santa Marta", "Colombia"),
        ("BGA", "Bucaramanga", "Colombia"), ("PEI", "Pereira", "Colombia"), ("MZL", "Manizales", "Colombia"),
        ("IBE", "Ibagué", "Colombia"), ("NEI", "Neiva", "Colombia"), ("VUP", "Valledupar", "Colombia"),
        ("CUC", "Cúcuta", "Colombia"), ("ARM", "Armenia", "Colombia"), ("PSO", "Pasto", "Colombia"),
        ("MTR", "Montería", "Colombia"), ("VVC", "Villavicencio", "Colombia"), ("SOA", "Sabaneta", "Colombia"),
    ]},
    "AND": {"region": "Andean", "stations": 10, "cities": [
        ("LIM", "Lima", "Perú"), ("AQP", "Arequipa", "Perú"), ("TRU", "Trujillo", "Perú"),
        ("UIO", "Quito", "Ecuador"), ("GYE", "Guayaquil", "Ecuador"), ("CUE", "Cuenca", "Ecuador"),
        ("LPB", "La Paz", "Bolivia"), ("VVI", "Santa Cruz", "Bolivia"),
        ("CCS", "Caracas", "Venezuela"), ("MAR", "Maracaibo", "Venezuela"),
    ]},
    "CAM": {"region": "Central America", "stations": 8, "cities": [
        ("SAL", "San Salvador", "El Salvador"), ("SAP", "San Pedro Sula", "Honduras"),
        ("GUA", "Ciudad de Guatemala", "Guatemala"), ("MGA", "Managua", "Nicaragua"),
        ("SJO", "San José", "Costa Rica"), ("PTY", "Ciudad de Panamá", "Panamá"),
        ("PAP", "David", "Panamá"), ("TGU", "Tegucigalpa", "Honduras"),
    ]},
    "SAM": {"region": "South America", "stations": 6, "cities": [
        ("GRU", "São Paulo", "Brasil"), ("GIG", "Río de Janeiro", "Brasil"),
        ("SCL", "Santiago", "Chile"), ("EZE", "Buenos Aires", "Argentina"),
        ("MVD", "Montevideo", "Uruguay"), ("ASU", "Asunción", "Paraguay"),
    ]},
    "CAR": {"region": "Caribbean", "stations": 6, "cities": [
        ("SDQ", "Santo Domingo", "República Dominicana"), ("PUJ", "Punta Cana", "República Dominicana"),
        ("STI", "Santiago de los Caballeros", "República Dominicana"),
        ("SJU", "San Juan", "Puerto Rico"), ("AUA", "Oranjestad", "Aruba"),
        ("CUR", "Willemstad", "Curazao"),
    ]},
    "MEX": {"region": "Mexico", "stations": 6, "cities": [
        ("MEX", "Ciudad de México", "México"), ("GDL", "Guadalajara", "México"),
        ("MTY", "Monterrey", "México"), ("CUN", "Cancún", "México"),
        ("PUE", "Puebla", "México"), ("QRO", "Querétaro", "México"),
    ]},
}

STORE_FORMATS = ["Flagship", "Mall", "Street", "Outlet", "Franchise"]
BRANDS = ["Punto Blanco", "Gef", "Baby Fresh", "Galax", "Casino", "Parfois"]
LOYALTY_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
PRODUCT_CATEGORIES = ["Underwear", "Apparel", "Denim", "Socks", "Kids", "Accessories"]
CHANNELS = ["Web", "App", "Store", "Outlet", "Franchise"]
DISCOUNT_TYPES = ["percentage", "fixed_amount", "points_bonus", "free_shipping"]
ACCESSORIES = ["Cinturón", "Medias", "Gorra", "Bolso", "Calcetines", "Bufanda"]

print(f"Target: {CATALOG}.{SCHEMA}")
print(f"Total stores: {sum(m['stations'] for m in MARKETS.values())}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Catalog & Schema

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"✅ {CATALOG}.{SCHEMA} ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 1: dim_stores

# COMMAND ----------

import pandas as pd
import numpy as np
from datetime import date, timedelta

np.random.seed(42)

# Lat/lon centroids per region (approximate)
LAT_RANGES = {"COL": (-4, 12), "AND": (-18, 2), "CAM": (8, 18),
              "SAM": (-35, -10), "CAR": (15, 22), "MEX": (16, 32)}
LON_RANGES = {"COL": (-79, -67), "AND": (-81, -63), "CAM": (-92, -77),
              "SAM": (-71, -34), "CAR": (-72, -63), "MEX": (-118, -86)}

rows = []
store_seq = 0
all_codes = []

for market_code, info in MARKETS.items():
    for i in range(info["stations"]):
        city_iata, city_name, country = info["cities"][i % len(info["cities"])]
        store_seq += 1
        brand = np.random.choice(BRANDS, p=[0.22, 0.28, 0.15, 0.12, 0.15, 0.08])
        brand_code = {"Punto Blanco": "PB", "Gef": "GF", "Baby Fresh": "BF",
                      "Galax": "GX", "Casino": "CS", "Parfois": "PF"}[brand]
        store_code = f"{brand_code}-{city_iata}-{(store_seq % 999):03d}"
        store_id = f"STR-{market_code}-{store_seq:04d}"
        all_codes.append(store_code)
        sformat = np.random.choice(STORE_FORMATS, p=[0.08, 0.45, 0.20, 0.12, 0.15])
        opened = date(1990, 1, 1) + timedelta(days=int(np.random.uniform(0, 365 * 35)))
        lat = round(np.random.uniform(*LAT_RANGES[market_code]), 6)
        lon = round(np.random.uniform(*LON_RANGES[market_code]), 6)
        is_24h = False  # retail stores rarely 24h
        # staff_count: small street ~3, mall ~6, flagship ~15
        format_staff_base = {"Flagship": 18, "Mall": 7, "Street": 4, "Outlet": 5, "Franchise": 3}[sformat]
        staff_count = max(2, int(np.random.normal(format_staff_base, 2)))
        # annual_traffic_target: total visitors per year
        annual_traffic_target = int(staff_count * np.random.uniform(15000, 35000))

        rows.append({
            "store_id": store_id,
            "store_code": store_code,
            "store_name": f"{brand} — {city_name}",
            "market": market_code,
            "region_name": info["region"],
            "country_name": country,
            "city": city_name,
            "brand": brand,
            "store_format": sformat,
            "opening_date": opened,
            "latitude": lat,
            "longitude": lon,
            "is_24h": is_24h,
            "staff_count": staff_count,
            "annual_traffic_target": annual_traffic_target,
        })

df_stores = pd.DataFrame(rows)

# ── Inject DQ issues ──
# 15 rows with NULL market
null_idx = np.random.choice(len(df_stores), 15, replace=False)
df_stores.loc[null_idx, "market"] = None

# 8 rows with future opening_date
future_idx = np.random.choice(len(df_stores), 8, replace=False)
df_stores.loc[future_idx, "opening_date"] = pd.Timestamp("2027-06-15").date()

# 12 rows with lat/lon = 0.0, 0.0
zero_idx = np.random.choice(len(df_stores), 12, replace=False)
df_stores.loc[zero_idx, ["latitude", "longitude"]] = 0.0

# 5 duplicate store_ids
dup_idx = np.random.choice(len(df_stores), 5, replace=False)
for idx in dup_idx:
    source_idx = np.random.choice([i for i in range(len(df_stores)) if i != idx])
    df_stores.loc[idx, "store_id"] = df_stores.loc[source_idx, "store_id"]

# 20 rows with inconsistent casing on store_format
case_idx = np.random.choice(len(df_stores), 20, replace=False)
df_stores.loc[case_idx, "store_format"] = df_stores.loc[case_idx, "store_format"].str.lower()

# 8 staff_count outliers (impossibly high/negative)
outlier_idx = np.random.choice(len(df_stores), 8, replace=False)
outlier_vals = [0, 0, -3, 250, 320, 999, 1500, -7]
for i, idx in enumerate(outlier_idx):
    df_stores.loc[idx, "staff_count"] = outlier_vals[i]

print(f"dim_stores: {len(df_stores)} rows")
print(f"  DQ issues: 15 null markets, 8 future dates, 12 zero coords, 5 dup IDs, 20 bad casing, 8 staff outliers")

sdf = spark.createDataFrame(df_stores)
sdf.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.dim_stores")
print(f"✅ {CATALOG}.{SCHEMA}.dim_stores written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 2: fact_daily_sales

# COMMAND ----------

# Valid store IDs for FK generation (drop duplicates / nulls first)
valid_stores = df_stores.dropna(subset=["market"])["store_id"].unique().tolist()
store_market = df_stores.set_index("store_id")["market"].to_dict()
store_brand = df_stores.set_index("store_id")["brand"].to_dict()

date_range = pd.date_range("2024-01-01", "2026-04-13", freq="D")
all_sales = []

# Cap to ~70% of stores to keep volume manageable in workshop clusters.
sample_stores = valid_stores[:int(len(valid_stores) * 0.7)]

for store_id in sample_stores:
    store_market_code = store_market.get(store_id, "COL")
    brand = store_brand.get(store_id, "Punto Blanco")

    # Base transactions per day varies by market (Colombia hubs drive more)
    base_tx = {"COL": 95, "AND": 55, "CAM": 45, "SAM": 50, "CAR": 35, "MEX": 80}.get(store_market_code, 60)
    base_ticket = {"COL": 28, "AND": 32, "CAM": 30, "SAM": 38, "CAR": 34, "MEX": 27}.get(store_market_code, 30)
    # Brand premium adjustment
    brand_mult = {"Punto Blanco": 1.25, "Gef": 1.0, "Baby Fresh": 0.85,
                  "Galax": 0.9, "Casino": 1.1, "Parfois": 1.3}.get(brand, 1.0)

    for d in date_range:
        # Retail: weekends much higher
        dow_mult = {0: 0.85, 1: 0.80, 2: 0.85, 3: 0.95, 4: 1.20, 5: 1.50, 6: 1.30}[d.dayofweek]
        # Apparel seasonality: spike Dec (holidays), May (Mother's day), back-to-school July
        month_mult = {1: 0.85, 2: 0.80, 3: 0.95, 4: 0.98, 5: 1.18, 6: 0.95,
                      7: 1.10, 8: 1.05, 9: 0.95, 10: 1.00, 11: 1.25, 12: 1.45}[d.month]
        years_from_start = (d - pd.Timestamp("2024-01-01")).days / 365
        growth = 1 + 0.05 * years_from_start  # ~5% YoY growth
        noise = np.random.normal(1.0, 0.12)

        transactions = max(int(base_tx * dow_mult * month_mult * growth * noise), 1)
        avg_conversion = round(np.clip(np.random.normal(0.18, 0.04), 0.05, 0.45), 3)
        traffic = int(transactions / max(avg_conversion, 0.05))
        units_per_tx = round(np.random.normal(2.2, 0.4), 2)
        units_sold = int(transactions * units_per_tx)

        avg_ticket = round(base_ticket * brand_mult * month_mult * np.random.normal(1.0, 0.10), 2)
        revenue = round(transactions * avg_ticket, 2)
        accessories_rev = round(revenue * np.random.uniform(0.05, 0.18), 2)
        cogs = round(revenue * np.random.uniform(0.45, 0.62), 2)

        on_shelf_pct = round(np.clip(np.random.normal(0.92, 0.05), 0.55, 1.0), 3)
        returns_count = int(transactions * np.random.uniform(0, 0.06))

        all_sales.append({
            "sale_date": d.date(),
            "store_id": store_id,
            "transactions": transactions,
            "returns_count": returns_count,
            "units_sold": units_sold,
            "conversion_rate": avg_conversion,
            "avg_ticket_usd": avg_ticket,
            "revenue_usd": revenue,
            "accessories_revenue_usd": accessories_rev,
            "cogs_usd": cogs,
            "on_shelf_availability_pct": on_shelf_pct,
        })

df_sales = pd.DataFrame(all_sales)

# ── Inject DQ issues ──
# 200 rows: revenue = 0 but units_sold > 0
zero_rev_idx = np.random.choice(len(df_sales), 200, replace=False)
df_sales.loc[zero_rev_idx, "revenue_usd"] = 0.0

# 50 rows: negative avg_ticket_usd
neg_ticket_idx = np.random.choice(len(df_sales), 50, replace=False)
df_sales.loc[neg_ticket_idx, "avg_ticket_usd"] = -1.0

# 30 rows: NULL sale_date
null_date_idx = np.random.choice(len(df_sales), 30, replace=False)
df_sales.loc[null_date_idx, "sale_date"] = None

# 40 rows: on_shelf_availability_pct out of [0,1] range
bad_pct_idx = np.random.choice(len(df_sales), 40, replace=False)
df_sales.loc[bad_pct_idx, "on_shelf_availability_pct"] = df_sales.loc[bad_pct_idx, "on_shelf_availability_pct"] + 0.25

print(f"fact_daily_sales: {len(df_sales)} rows")
print(f"  DQ issues: 200 zero revenue, 50 negative tickets, 30 null dates, 40 bad on_shelf_pct")

sdf_sales = spark.createDataFrame(df_sales)
sdf_sales.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.fact_daily_sales")
print(f"✅ {CATALOG}.{SCHEMA}.fact_daily_sales written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 3: fact_loyalty_activity

# COMMAND ----------

# Crystal Rewards loyalty program activity
member_rows = []
n_members = 5000
member_ids = [f"CRY-{np.random.choice(list(MARKETS.keys()))}-{i:07d}" for i in range(1, n_members + 1)]
activity_dates = pd.date_range("2025-10-01", "2026-04-13", freq="D")

for _ in range(200000):
    mid = np.random.choice(member_ids)
    market_code = mid.split("-")[1]
    store = np.random.choice(sample_stores)
    preferred_store = np.random.choice(sample_stores)
    ad = pd.Timestamp(np.random.choice(activity_dates)).date()
    tier = np.random.choice(LOYALTY_TIERS, p=[0.55, 0.25, 0.15, 0.05])
    brand_p = np.random.choice(BRANDS, p=[0.22, 0.28, 0.15, 0.12, 0.15, 0.08])
    product_cat = np.random.choice(PRODUCT_CATEGORIES, p=[0.25, 0.25, 0.15, 0.15, 0.12, 0.08])
    points_earned = int(np.random.uniform(50, 1200))
    points_redeemed = int(np.random.uniform(0, 6000)) if np.random.random() < 0.18 else 0
    basket_value = round(np.random.uniform(15, 280), 2)
    accessory = np.random.choice(ACCESSORIES + [None], p=[0.14, 0.14, 0.10, 0.10, 0.12, 0.10, 0.30])
    channel = np.random.choice(CHANNELS, p=[0.20, 0.25, 0.40, 0.10, 0.05])

    member_rows.append({
        "activity_date": ad,
        "customer_id": mid,
        "store_id": store,
        "preferred_store_id": preferred_store,
        "market": market_code,
        "loyalty_tier": tier,
        "brand_purchased": brand_p,
        "product_category": product_cat,
        "points_earned": points_earned,
        "points_redeemed": points_redeemed,
        "basket_value_usd": basket_value,
        "accessory_purchased": accessory,
        "channel": channel,
    })

df_loyalty = pd.DataFrame(member_rows)

# ── Inject DQ issues ──
# 100 rows: lowercase loyalty_tier
tier_case_idx = np.random.choice(len(df_loyalty), 100, replace=False)
df_loyalty.loc[tier_case_idx, "loyalty_tier"] = df_loyalty.loc[tier_case_idx, "loyalty_tier"].str.lower()

# 40 rows: negative points_earned
neg_pts_idx = np.random.choice(len(df_loyalty), 40, replace=False)
df_loyalty.loc[neg_pts_idx, "points_earned"] = -250

# 25 rows: orphan market code "XX"
orphan_idx = np.random.choice(len(df_loyalty), 25, replace=False)
df_loyalty.loc[orphan_idx, "market"] = "XX"
df_loyalty.loc[orphan_idx, "customer_id"] = "CRY-XX-0000000"

# 80 rows: store_id not in dim_stores (referential integrity break)
fake_sids = [f"STR-ZZ-{9000+i:04d}" for i in range(80)]
ref_break_idx = np.random.choice(len(df_loyalty), 80, replace=False)
for i, idx in enumerate(ref_break_idx):
    df_loyalty.loc[idx, "store_id"] = fake_sids[i]

print(f"fact_loyalty_activity: {len(df_loyalty)} rows")
print(f"  DQ issues: 100 lowercase tiers, 40 negative points, 25 orphan XX, 80 ref integrity breaks")

sdf_loyalty = spark.createDataFrame(df_loyalty)
sdf_loyalty.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.fact_loyalty_activity")
print(f"✅ {CATALOG}.{SCHEMA}.fact_loyalty_activity written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 4: fact_promotions

# COMMAND ----------

promo_rows = []
promo_names = [
    "Hot Sale Crystal", "2x1 Punto Blanco", "Black Friday Crystal", "Cyber Monday",
    "Día de la Madre", "Día del Padre", "Vuelta al Cole", "Aniversario Gef",
    "Baby Fresh Celebration", "Galax Limited Drop", "Madrugadores en Tienda",
    "App Exclusive Crystal", "Combo Familia", "Promo Verano", "Doble Puntos Fin de Semana",
    "Casino Big Sale", "Parfois Accessories Week", "Liquidación Outlet",
]

for year in [2024, 2025, 2026]:
    n_promos = 60 if year < 2026 else 30
    for i in range(n_promos):
        start = date(year, 1, 1) + timedelta(days=int(np.random.uniform(0, 330 if year < 2026 else 100)))
        duration = int(np.random.uniform(5, 35))
        end = start + timedelta(days=duration)
        market = np.random.choice(list(MARKETS.keys()) + ["ALL"], p=[0.10]*6 + [0.40])
        dtype = np.random.choice(DISCOUNT_TYPES, p=[0.55, 0.25, 0.15, 0.05])
        dval = {"percentage": np.random.choice([10, 15, 20, 25, 30, 50]),
                "fixed_amount": np.random.choice([5, 10, 20, 35, 60]),
                "points_bonus": np.random.choice([100, 250, 500, 1000, 2500]),
                "free_shipping": 0}[dtype]
        target_tier = np.random.choice([None, "Platinum", "Gold", "Silver", "Bronze"], p=[0.45, 0.10, 0.20, 0.15, 0.10])
        target_brand = np.random.choice([None] + BRANDS, p=[0.40] + [0.10]*6)
        tx_count = int(np.random.uniform(800, 60000))
        budget = round(np.random.uniform(5000, 180000), 2) if np.random.random() < 0.8 else None

        promo_rows.append({
            "promo_id": f"PROMO-{year}-{i+1:03d}",
            "promo_name": np.random.choice(promo_names),
            "start_date": start,
            "end_date": end,
            "market": market,
            "discount_type": dtype,
            "discount_value": float(dval),
            "target_tier": target_tier,
            "target_brand": target_brand,
            "transaction_count": tx_count,
            "budget_usd": budget,
        })

df_promos = pd.DataFrame(promo_rows)

# ── Inject DQ issues ──
# 3 promos: end_date BEFORE start_date
bad_date_idx = np.random.choice(len(df_promos), 3, replace=False)
for idx in bad_date_idx:
    df_promos.loc[idx, "end_date"] = df_promos.loc[idx, "start_date"] - timedelta(days=10)

# 5 promos: discount_value > 100 for percentage type
pct_idx = df_promos[df_promos["discount_type"] == "percentage"].index
if len(pct_idx) >= 5:
    bad_pct_idx = np.random.choice(pct_idx, 5, replace=False)
    df_promos.loc[bad_pct_idx, "discount_value"] = 150.0

# 10 promos: NULL promo_name
null_name_idx = np.random.choice(len(df_promos), 10, replace=False)
df_promos.loc[null_name_idx, "promo_name"] = None

print(f"fact_promotions: {len(df_promos)} rows")
print(f"  DQ issues: 3 inverted dates, 5 impossible discounts, 10 null names")

sdf_promos = spark.createDataFrame(df_promos)
sdf_promos.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.fact_promotions")
print(f"✅ {CATALOG}.{SCHEMA}.fact_promotions written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 5: fact_daily_kpis

# COMMAND ----------

kpi_rows = []
markets_list = list(MARKETS.keys())

for market_code in markets_list:
    market_sids = df_stores[df_stores["market"] == market_code]["store_id"].tolist()
    n_stores = len(market_sids)

    for d in date_range:
        d_date = d.date()
        market_data = df_sales[(df_sales["store_id"].isin(market_sids)) & (df_sales["sale_date"] == d_date)]

        if len(market_data) == 0:
            total_tx = int(np.random.uniform(200, 1200))
            total_units = int(total_tx * np.random.uniform(1.8, 2.8))
            total_rev = round(total_tx * np.random.uniform(22, 45), 2)
        else:
            total_tx = int(market_data["transactions"].sum())
            total_units = int(market_data["units_sold"].sum())
            total_rev = round(market_data["revenue_usd"].sum(), 2)

        avg_ticket = round(total_rev / max(total_tx, 1), 2)
        avg_conversion = round(np.clip(np.random.normal(0.18, 0.04), 0.05, 0.40), 3)
        on_shelf_pct = round(np.clip(np.random.normal(0.92, 0.05), 0.55, 1.0), 3)
        active_members = int(np.random.uniform(8000, 45000))
        new_members = int(np.random.uniform(30, 600))

        yoy_growth = None
        if d.year >= 2025:
            yoy_growth = round(np.random.normal(0.05, 0.06), 4)

        kpi_rows.append({
            "kpi_date": d_date,
            "market": market_code,
            "total_stores": n_stores,
            "total_transactions": total_tx,
            "total_units": total_units,
            "total_revenue_usd": total_rev,
            "avg_ticket_usd": avg_ticket,
            "avg_conversion_rate": avg_conversion,
            "on_shelf_availability_pct": on_shelf_pct,
            "active_loyalty_members": active_members,
            "new_loyalty_members": new_members,
            "yoy_revenue_growth": yoy_growth,
        })

df_kpis = pd.DataFrame(kpi_rows)

# ── Inject DQ issues ──
# 20 rows: total_units = 0 but revenue > 0
zero_units_idx = np.random.choice(len(df_kpis), 20, replace=False)
df_kpis.loc[zero_units_idx, "total_units"] = 0

# 5 rows: market = "UNKNOWN"
unknown_idx = np.random.choice(len(df_kpis), 5, replace=False)
df_kpis.loc[unknown_idx, "market"] = "UNKNOWN"

# 3 rows: yoy_revenue_growth = 999.99 (sentinel outlier)
sentinel_idx = np.random.choice(df_kpis[df_kpis["yoy_revenue_growth"].notna()].index, 3, replace=False)
df_kpis.loc[sentinel_idx, "yoy_revenue_growth"] = 999.99

print(f"fact_daily_kpis: {len(df_kpis)} rows")
print(f"  DQ issues: 20 zero-units with revenue, 5 UNKNOWN market, 3 sentinel outliers")

sdf_kpis = spark.createDataFrame(df_kpis)
sdf_kpis.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.fact_daily_kpis")
print(f"✅ {CATALOG}.{SCHEMA}.fact_daily_kpis written")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation Summary

# COMMAND ----------

print("=" * 60)
print("CRYSTAL GENIE CODE WORKSHOP — DATA GENERATION SUMMARY")
print("=" * 60)

tables = ["dim_stores", "fact_daily_sales", "fact_loyalty_activity", "fact_promotions", "fact_daily_kpis"]
for t in tables:
    count = spark.sql(f"SELECT COUNT(*) as cnt FROM {CATALOG}.{SCHEMA}.{t}").collect()[0]["cnt"]
    print(f"  {CATALOG}.{SCHEMA}.{t}: {count:,} rows")

print()
print("DQ Issues Summary:")
print("  dim_stores: 15 null markets, 8 future dates, 12 zero coords, 5 dup IDs, 20 bad casing, 8 staff outliers")
print("  fact_daily_sales: 200 zero revenue, 50 negative tickets, 30 null dates, 40 bad on_shelf_pct")
print("  fact_loyalty_activity: 100 lowercase tiers, 40 negative points, 25 orphan XX, 80 ref breaks")
print("  fact_promotions: 3 inverted dates, 5 impossible discounts, 10 null names")
print("  fact_daily_kpis: 20 zero-units with revenue, 5 UNKNOWN market, 3 sentinel outliers")
print()
print(f"Total DQ defects: ~360")
print("=" * 60)
print("✅ Data generation complete. Ready for workshop.")

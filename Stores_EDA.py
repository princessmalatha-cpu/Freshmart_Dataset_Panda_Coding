# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC ##Import Libraries

# COMMAND ----------

import pandas as pd
import numpy as np

# COMMAND ----------

# MAGIC %md
# MAGIC ##Data ingestion :stores table

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

stores=spark.table("freshmart_catalog.freshmart_schema.stores_fresh_mart_dataset_1_3")  # calls pandas DataFrame
stores=stores.toPandas()  # converts spark DataFrame into Pandas
display(stores)  # Ingesting the data

# COMMAND ----------

# MAGIC %md
# MAGIC ##Data Inspection

# COMMAND ----------

stores.shape

# COMMAND ----------

stores.dtypes

# COMMAND ----------

stores.isnull().sum()

# COMMAND ----------

stores.duplicated().sum()


# COMMAND ----------

number_of_duplicates=stores.duplicated().sum()#counting the number of duplicates in every row
print(f"The number of Duplicates is{number_of_duplicates}" )

# COMMAND ----------

#checking for different valuesin a column/select distinct by one column
stores['store_format'].unique()

# COMMAND ----------

#how many stores do we have
stores["store_id"].nunique()

# COMMAND ----------

#how many times does one row appear in your data (breakdowwn of store formats)
stores['store_format'].value_counts()

# COMMAND ----------

stores["province"].value_counts()

# COMMAND ----------

stores["floor_area_sqm"].describe().T

# COMMAND ----------

print(stores["floor_area_sqm"].min())
print(stores["floor_area_sqm"].mean())
print(stores["floor_area_sqm"].std())
print(stores["floor_area_sqm"].max())

# COMMAND ----------



# COMMAND ----------

stores.groupby("store_format")["floor_area_sqm"].agg(
    stores=("count"),
    min_area=("min"),
    mean_area=("mean"),
    max_area=("max")
)

# COMMAND ----------



# COMMAND ----------

stores["region_manager"].value_counts()

# COMMAND ----------

print(stores["opened_year"].min())
print(stores["opened_year"].max())

# COMMAND ----------

print(stores["has_nearby_competitor"].value_counts())
#12 of my stores have a nearby competitor 

# COMMAND ----------

# MAGIC %md
# MAGIC #Ingesting stockouts table

# COMMAND ----------


stockouts=spark.table("freshmart_catalog.freshmart_schema.stockouts_fresh_mart_dataset_1_3")  # calls pandas DataFrame
stockouts=stockouts.toPandas()  # converts spark DataFrame into Pandas
display(stockouts) # Ingesting the data

# COMMAND ----------

 

# COMMAND ----------

stockouts.shape

# COMMAND ----------

stockouts.dtypes

# COMMAND ----------

stockouts.isnull().sum()

# COMMAND ----------

#checking for duplicates 
stockouts.duplicated().sum()


# COMMAND ----------

stockouts["date"] = pd.to_datetime(stockouts["date"])
stockouts["month"] = stockouts["date"].dt.month
stockouts["half"] = stockouts["month"].apply(lambda m: "First Half" if m <= 6 else "Second Half")

# 1. By half
print(stockouts["half"].value_counts())

# 2. By category
print(stockouts["category"].value_counts())

# 3. By half AND category
stockouts.groupby(["half", "category"]).agg(
    stockouts=("stockout_id", "nunique"),
    avg_duration=("duration_hours", "mean"),
    total_hours_lost=("duration_hours", "sum")
).reset_index()

# COMMAND ----------

stockouts.groupby(stockouts["date"].dt.to_period("M")).agg(
    stockouts=("stockout_id", "nunique"),
    total_hours=("duration_hours", "sum")
)

# COMMAND ----------

# MAGIC %md
# MAGIC #Ingesting transactions table

# COMMAND ----------

import pandas as pd
#Ingesting transactions table
transactions=spark.table("freshmart_catalog.freshmart_schema.transactions_fresh_mart_dataset_1_1")
transactions=transactions.toPandas()
display(transactions)


# COMMAND ----------

transactions.dtypes

# COMMAND ----------


transactions.isnull().sum()

# COMMAND ----------

  # Convert transaction_date into datetime format
transactions["transaction_date"] = pd.to_datetime(
transactions["transaction_date"],
    errors="coerce"
)

# COMMAND ----------

transactions.dtypes

# COMMAND ----------

transactions["basket_value_zar"]=pd.to_numeric(
    transactions["basket_value_zar"], errors='coerce')


# COMMAND ----------

transactions.dtypes

# COMMAND ----------

# DBTITLE 1,Drop nulls from transactions
 # Remove records without essential transaction information
transactions = transactions.dropna(
    subset=["transaction_id", "transaction_date",
            "basket_value_zar", "num_items"]
)

# COMMAND ----------

# DBTITLE 1,Dedupe and filter 2025 transactions
 # Remove duplicate transaction IDs
transactions = transactions.drop_duplicates(subset="transaction_id")

# Keep valid 2025 transactions
transactions = transactions[
    (transactions["transaction_date"] >= "2025-01-01") &
    (transactions["transaction_date"] < "2026-01-01")
]

# COMMAND ----------

# DBTITLE 1,Join store info onto transactions
# Moved from above the transactions ingestion to fix notebook ordering
# (previously used `transactions` before it was defined — flagged in review)
tx_with_store = transactions.merge(
    stores[["store_id", "store_format", "floor_area_sqm", "has_nearby_competitor"]],
    on="store_id",
    how="left"
)

# COMMAND ----------

# DBTITLE 1,Sales per sqm by half and store format
 # Total sales per store, then divide by its floor area
tx_sales = tx_with_store.copy()

# Make types safe regardless of execution order
tx_sales["transaction_date"] = pd.to_datetime(tx_sales["transaction_date"])
tx_sales["basket_value_zar"] = pd.to_numeric(tx_sales["basket_value_zar"], errors="coerce")

# First Half = Jan-Jun, Second Half = Jul-Dec
tx_sales["half"] = np.where(
    tx_sales["transaction_date"].dt.month <= 6,
    "First Half",
    "Second Half"
)

store_sales = tx_sales.groupby(["half", "store_id"]).agg(
    total_sales=("basket_value_zar", "sum"),
    transactions=("transaction_id", "nunique"),
    avg_basket=("basket_value_zar", "mean")
).reset_index()

# Bring in store_format and floor_area_sqm from the stores table
store_sales = store_sales.merge(
    stores[["store_id", "store_format", "floor_area_sqm"]],
    on="store_id",
    how="left"
)

store_sales["sales_per_sqm"] = store_sales["total_sales"] / store_sales["floor_area_sqm"]

store_sales.groupby(["half", "store_format"]).agg(
    avg_basket=("avg_basket", "mean"),
    avg_sales_per_sqm=("sales_per_sqm", "mean")
).reset_index()

# COMMAND ----------



# COMMAND ----------

import numpy as np
transactions["period"]=np.where(
    transactions["transaction_date"].dt.month <= 6,
    "First Half",
    "Second Half"
)
display(transactions)



# COMMAND ----------

# MAGIC %md
# MAGIC ##Data validation, number of transactions

# COMMAND ----------

transactions.shape

# COMMAND ----------

#Split the transactions into two groups based on the period
results = transactions.groupby("period").agg(
    transactions=("transaction_id", "nunique"),
    total_sales=("basket_value_zar", "sum"),
    average_basket_value=("basket_value_zar", "mean"),
    average_items=("num_items", "mean")
).reset_index()

results

# COMMAND ----------

first_half = results[
    results["period"] == "First Half"
].iloc[0]

# COMMAND ----------

 second_half = results[
    results["period"] == "Second Half"
].iloc[0]

# COMMAND ----------


abv_change=(
    (second_half["average_basket_value"] -
     first_half["average_basket_value"])
    / first_half["average_basket_value"]
) * 100


# COMMAND ----------

 
print(f"First Half ABV: R{first_half['average_basket_value']:.2f}")

print(f"Second Half ABV: R{second_half['average_basket_value']:.2f}")

print(f"Percentage Change: {abv_change:.2f}%")

# COMMAND ----------

 # 1. Join competitor info onto every transaction
tx_with_store = transactions.merge(
    stores[["store_id", "has_nearby_competitor", "competitor_open_date"]],
    on="store_id",
    how="left"
)




# COMMAND ----------

transactions["transaction_date"] = pd.to_datetime(transactions["transaction_date"])

transactions["year"] = transactions["transaction_date"].dt.year
transactions["month"] = transactions["transaction_date"].dt.month

# First Half = Jan-Jun, Second Half = Jul-Dec, for EACH year
transactions["half"] = transactions["month"].apply(
    lambda m: "First Half" if m <= 6 else "Second Half"
)

transactions["year_half"] = transactions["year"].astype(str) + " - " + transactions["half"]


# COMMAND ----------

transactions["transaction_date"] = pd.to_datetime(transactions["transaction_date"])

transactions["year"] = transactions["transaction_date"].dt.year
transactions["month"] = transactions["transaction_date"].dt.month

# First Half = Jan-Jun, Second Half = Jul-Dec, for EACH year
transactions["half"] = transactions["month"].apply(
    lambda m: "First Half" if m <= 6 else "Second Half"
)

transactions["year_half"] = transactions["year"].astype(str) + " - " + transactions["half"]
display(transactions)

# COMMAND ----------

print(transactions["transaction_date"].min())
print(transactions["transaction_date"].max())

# COMMAND ----------

 # tx_with_store already has transaction_date, so just create year_half on it
tx_with_store["transaction_date"] = pd.to_datetime(tx_with_store["transaction_date"])

tx_with_store["year"] = tx_with_store["transaction_date"].dt.year
tx_with_store["month"] = tx_with_store["transaction_date"].dt.month

tx_with_store["half"] = tx_with_store["month"].apply(
    lambda m: "First Half" if m <= 6 else "Second Half"
)

tx_with_store["year_half"] = tx_with_store["year"].astype(str) + " - " + tx_with_store["half"]

tx_with_store[["transaction_date", "year", "half", "year_half"]].head()

# COMMAND ----------

# DBTITLE 1,Stockout impact on baskets by half
# Moved from the stockouts section to fix notebook ordering
# (previously used tx_with_store["half"] before it was created — flagged in review)
 # Count stockouts per store
stock_per_store = stockouts.groupby("store_id").agg(
    num_stockouts=("stockout_id", "nunique"),
    total_hours_lost=("duration_hours", "sum")
).reset_index()

# Merge onto stores
stores_with_stock = stores.merge(stock_per_store, on="store_id", how="left")
stores_with_stock["num_stockouts"] = stores_with_stock["num_stockouts"].fillna(0)

# Now merge that onto transactions and compare
tx2 = tx_with_store.merge(
    stores_with_stock[["store_id", "num_stockouts"]],
    on="store_id", how="left"
)

tx2.groupby("half").agg(
    avg_basket=("basket_value_zar", "mean")
)

# Split stores into High vs Low stockout
tx2["stock_level"] = tx2["num_stockouts"].apply(lambda x: "High stockouts" if x >= 5 else "Low stockouts")

tx2.groupby(["half", "stock_level"]).agg(
    transactions=("transaction_id", "nunique"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean")
).reset_index()

# COMMAND ----------

# DBTITLE 1,Price per item by half
# Moved alongside the stockout comparison to fix notebook ordering
# (previously used tx_with_store["half"] before it was created — flagged in review)
# to show price vs mix in one line
tx_with_store["price_per_item"] = tx_with_store["basket_value_zar"] / tx_with_store["num_items"]
tx_with_store.groupby("half")["price_per_item"].mean()

#If price per item also went up, the problem is not that the customers bought thr product at a cheaper price. It is that they bought less of it.

# COMMAND ----------

  # 2. Now compare First Half vs Second Half, split by competitor
by_comp_year = tx_with_store.groupby(["year_half", "has_nearby_competitor"]).agg(
    transactions=("transaction_id", "nunique"),
    total_sales=("basket_value_zar", "sum"),
    average_basket_value=("basket_value_zar", "mean"),
    average_items=("num_items", "mean")
).reset_index()

by_comp_year

# COMMAND ----------



# COMMAND ----------

transactions['month']=pd.to_datetime(transactions["transaction_date"]).dt.to_period("M")

# COMMAND ----------

transactions.groupby("month")["basket_value_zar"].mean().plot() 

# COMMAND ----------

# DBTITLE 1,Monthly avg basket by store format chart
import matplotlib.pyplot as plt

monthly_by_format = transactions.merge(
    stores[["store_id", "store_format"]],
    on="store_id",
    how="left"
)

monthly_by_format.groupby(["month", "store_format"])["basket_value_zar"].mean().unstack().plot(figsize=(10, 5))

plt.title("Average Basket Value by Month and Store Format (2025)")
plt.ylabel("Avg Basket Value (ZAR)")
plt.xlabel("Month")
plt.grid(alpha=0.3)
plt.show()

# COMMAND ----------

# DBTITLE 1,Avg basket by half and store format chart
 # 1. By Half + Format - your headline chart
chart_data = tx_with_store.merge(
    stores[["store_id", "store_format"]],
    on="store_id",
    how="left"
)
chart_data.groupby(["half", "store_format"])["basket_value_zar"].mean().unstack().plot(kind="bar")


# COMMAND ----------

# DBTITLE 1,Avg basket by half and competitor chart
 # 2. By Half + Competitor - proves competitor effect
tx_with_store.groupby(["half", "has_nearby_competitor"])["basket_value_zar"].mean().unstack().plot(kind="bar")

# COMMAND ----------

# DBTITLE 1,Summary: both drivers in one table
# MAGIC %md
# MAGIC ## Summary: both drivers in one table
# MAGIC
# MAGIC Customers kept visiting in the second half (transactions went UP: 31,109 → 33,221), but baskets shrank about 10%. The table below warehouses the two suspected drivers — stockouts and nearby competitors — plus the one we ruled out (pricing), side by side.

# COMMAND ----------

# DBTITLE 1,Driver summary table
# One comparison table for both suspected drivers (plus the ruled-out one).
# Visits held up in H2 (more transactions), so the question is why baskets shrank.

def half_split(df, seg_col):
    g = df.groupby(["half", seg_col]).agg(
        avg_items=("num_items", "mean"),
        avg_basket=("basket_value_zar", "mean"),
    ).reset_index()
    h1 = g[g["half"] == "First Half"].set_index(seg_col)
    h2 = g[g["half"] == "Second Half"].set_index(seg_col)
    return h1, h2

# Store counts for the segment labels
n_comp_yes = int((stores["has_nearby_competitor"] == "Yes").sum())
n_comp_no = int((stores["has_nearby_competitor"] == "No").sum())
stockout_counts = stockouts.groupby("store_id")["stockout_id"].nunique()
n_high = int((stockout_counts >= 5).sum())
n_low = int(stores["store_id"].nunique() - n_high)

rows = []

def add_rows(driver, df, seg_col, labels):
    h1, h2 = half_split(df, seg_col)
    for value, label in labels.items():
        rows.append({
            "Driver": driver,
            "Segment": label,
            "Metric": "Avg items per basket",
            "First Half": round(h1.loc[value, "avg_items"], 2),
            "Second Half": round(h2.loc[value, "avg_items"], 2),
        })

# Baseline: every store
rows += [
    {"Driver": "Baseline", "Segment": "All 42 stores", "Metric": "Avg items per basket",
     "First Half": round(first_half["average_items"], 2), "Second Half": round(second_half["average_items"], 2)},
    {"Driver": "Baseline", "Segment": "All 42 stores", "Metric": "Avg basket value (R)",
     "First Half": round(first_half["average_basket_value"], 2), "Second Half": round(second_half["average_basket_value"], 2)},
]

# Driver 1: nearby competitor (tx_with_store carries half + has_nearby_competitor)
add_rows("Competitor presence", tx_with_store, "has_nearby_competitor",
         {"Yes": f"WITH nearby competitor ({n_comp_yes} stores)",
          "No": f"WITHOUT competitor ({n_comp_no} stores)"})

# Driver 2: stockouts (tx2 carries half + stock_level)
add_rows("Stockouts", tx2, "stock_level",
         {"High stockouts": f"High-stockout stores, 5+ events ({n_high} stores)",
          "Low stockouts": f"Low-stockout stores, <5 events ({n_low} stores)"})

# Ruled out: pricing — price per item stayed flat, so customers bought FEWER items, not cheaper ones
ppi = tx_with_store.groupby("half")["price_per_item"].mean()
rows.append({
    "Driver": "Pricing (ruled out)", "Segment": "All 42 stores", "Metric": "Avg price per item (R)",
    "First Half": round(ppi["First Half"], 2), "Second Half": round(ppi["Second Half"], 2),
})

driver_summary = pd.DataFrame(rows)
driver_summary["Change"] = (driver_summary["Second Half"] - driver_summary["First Half"]).round(2)
driver_summary["% Change"] = (driver_summary["Change"] / driver_summary["First Half"] * 100).round(1)
driver_summary = driver_summary[["Driver", "Segment", "Metric", "First Half", "Second Half", "Change", "% Change"]]
display(driver_summary)

# COMMAND ----------

# DBTITLE 1,Summary takeaway
# MAGIC %md
# MAGIC **Takeaway:** customers kept visiting but left with fewer items — competitor exposure cuts deepest (−16.9% items at the 12 competitor stores vs −7.5% elsewhere), stockouts at just 6 stores deepen it (−12.9% vs −10.2%), and pricing stayed flat, ruling it out. This is an availability-and-competition problem, not a pricing one.

# COMMAND ----------

# DBTITLE 1,Store performance ranking
# MAGIC %md
# MAGIC ## Store performance ranking: who is declining?
# MAGIC
# MAGIC Every store compared on first-half vs second-half sales, with the two drivers (competitor presence, stockout count) overlaid so the worst performers can be read at a glance.

# COMMAND ----------

# DBTITLE 1,Rank stores by H1 vs H2 sales
# Rank all 42 stores by first-half vs second-half sales change,
# then overlay the two drivers (competitor presence, stockout count).

per = tx_sales.groupby(["half", "store_id"]).agg(
    total_sales=("basket_value_zar", "sum"),
    transactions=("transaction_id", "nunique"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
).reset_index()

w = per.pivot(index="store_id", columns="half")
w.columns = [f"{m}_{h.replace(' ', '_')}" for m, h in w.columns]
w = w.reset_index()

w = w.join(
    stores.set_index("store_id")[["store_name", "province", "store_format", "has_nearby_competitor"]],
    on="store_id"
)
stockout_counts = stockouts.groupby("store_id")["stockout_id"].nunique()
w["stockouts"] = w["store_id"].map(stockout_counts).fillna(0).astype(int)
w["sales_change_pct"] = ((w["total_sales_Second_Half"] - w["total_sales_First_Half"]) / w["total_sales_First_Half"] * 100).round(1)
w["items_change"] = (w["avg_items_Second_Half"] - w["avg_items_First_Half"]).round(1)

show_cols = ["store_id", "store_name", "province", "store_format",
             "has_nearby_competitor", "stockouts", "sales_change_pct", "items_change"]

print(f"{(w['sales_change_pct'] < 0).sum()} of {len(w)} stores declined in the second half")
print("\n10 worst performers:")
display(w.sort_values("sales_change_pct").head(10)[show_cols].reset_index(drop=True))
print("\n5 best performers:")
display(w.sort_values("sales_change_pct", ascending=False).head(5)[show_cols].reset_index(drop=True))

# COMMAND ----------

# DBTITLE 1,Province breakdown
# MAGIC %md
# MAGIC ## Province breakdown: where is the decline concentrated?
# MAGIC
# MAGIC Gauteng leads the decline on every measure — sales, items per basket, and basket value — and carries the most competitor-exposed stores; KwaZulu-Natal has the most stockout events but held up better overall.

# COMMAND ----------

# DBTITLE 1,Province breakdown by half
# Province-level decline: first half vs second half, with driver context

prov = tx_sales.merge(stores[["store_id", "province"]], on="store_id", how="left")
p = prov.groupby(["province", "half"]).agg(
    total_sales=("basket_value_zar", "sum"),
    transactions=("transaction_id", "nunique"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
).reset_index()

pw = p.pivot(index="province", columns="half")
pw.columns = [f"{m}_{h.replace(' ', '_')}" for m, h in pw.columns]
pw = pw.reset_index()
pw["sales_change_pct"] = ((pw["total_sales_Second_Half"] - pw["total_sales_First_Half"]) / pw["total_sales_First_Half"] * 100).round(1)
pw["items_change"] = (pw["avg_items_Second_Half"] - pw["avg_items_First_Half"]).round(2)
pw["basket_change_pct"] = ((pw["avg_basket_Second_Half"] - pw["avg_basket_First_Half"]) / pw["avg_basket_First_Half"] * 100).round(1)

# Driver context: competitor-exposed stores and stockout events per province
# (stockout_counts was built in the ranking cell: stockouts per store)
prov_ctx = stores.merge(stockout_counts.rename("stockout_events").reset_index(), on="store_id", how="left")
prov_ctx = prov_ctx.groupby("province").agg(
    stores=("store_id", "nunique"),
    competitor_stores=("has_nearby_competitor", lambda s: (s == "Yes").sum()),
    stockout_events=("stockout_events", "sum"),
).reset_index()

province_summary = pw.merge(prov_ctx, on="province").sort_values("sales_change_pct")
display(province_summary[["province", "stores", "competitor_stores", "stockout_events",
                          "sales_change_pct", "items_change", "basket_change_pct",
                          "total_sales_First_Half", "total_sales_Second_Half"]].reset_index(drop=True))

# COMMAND ----------

# DBTITLE 1,Loyalty vs non-loyalty
# MAGIC %md
# MAGIC ## Loyalty vs non-loyalty: who is driving the decline?
# MAGIC
# MAGIC Both groups kept visiting in the second half, but casual (non-loyalty) shoppers cut their baskets almost twice as hard as loyalty members — items −13.0% vs −7.6%, basket value −12.3% vs −7.0%. Loyalty members are more insulated but not immune (still −1.14 items per basket).

# COMMAND ----------

# DBTITLE 1,Loyalty breakdown by half
# Loyalty vs non-loyalty: same decline, or different?

g = tx_sales.groupby(["half", "is_loyalty_member"]).agg(
    transactions=("transaction_id", "nunique"),
    total_sales=("basket_value_zar", "sum"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
).reset_index()

loy = g.pivot(index="is_loyalty_member", columns="half")
loy.columns = [f"{m}_{h.replace(' ', '_')}" for m, h in loy.columns]
loy = loy.reset_index()
loy["sales_change_pct"] = ((loy["total_sales_Second_Half"] - loy["total_sales_First_Half"]) / loy["total_sales_First_Half"] * 100).round(1)
loy["items_change"] = (loy["avg_items_Second_Half"] - loy["avg_items_First_Half"]).round(2)
loy["basket_change_pct"] = ((loy["avg_basket_Second_Half"] - loy["avg_basket_First_Half"]) / loy["avg_basket_First_Half"] * 100).round(1)

display(loy[["is_loyalty_member", "transactions_First_Half", "transactions_Second_Half",
             "avg_items_First_Half", "avg_items_Second_Half", "items_change",
             "avg_basket_First_Half", "avg_basket_Second_Half", "basket_change_pct",
             "sales_change_pct"]])

# COMMAND ----------

# DBTITLE 1,Basket-size distribution
# MAGIC %md
# MAGIC ## Basket-size distribution: small trips are replacing big shops
# MAGIC
# MAGIC Small baskets (1–5 items) grew from 31.4% to 38.3% of transactions (+2,960 trips), while every band above 10 items shrank — the median basket fell from 16 to 13 items. All of the second-half traffic growth came from small top-up trips; big shops are disappearing in absolute terms, which is why visits rose while sales fell.

# COMMAND ----------

# DBTITLE 1,Basket-size bands by half
# Basket-size distribution: are small baskets becoming more common?

tx_sales["size_band"] = pd.cut(
    tx_sales["num_items"],
    bins=[0, 5, 10, 15, 20, 100],
    labels=["1-5 items", "6-10", "11-15", "16-20", "21+"],
)

band = tx_sales.groupby(["half", "size_band"], observed=True)["transaction_id"].nunique().unstack()

# Share of each half's transactions per band (row-wise — each row sums to 100%)
band_pct = (band.div(band.sum(axis=1), axis=0) * 100).round(1)
print("Share of each half's transactions per basket-size band (%):")
print(band_pct.to_string())

print("\nTransaction counts per band:")
print(band.to_string())

print("\nItem-count quartiles by half:")
print(tx_sales.groupby("half")["num_items"].quantile([0.25, 0.5, 0.75]).unstack().round(0).to_string())

# COMMAND ----------

# DBTITLE 1,Payment method non-factor
# MAGIC %md
# MAGIC ## Payment method: a non-factor for baskets
# MAGIC
# MAGIC Card, cash, and mobile all start within R2.65 of the same average basket (R288–291) and decline together (−8.6% to −10.8%), with identical small-basket mixes (~35%). Payment method neither drives nor protects against the decline — the only real movement is a mix shift: mobile payments grew +40% while cash fell −9%. Customers are changing how they pay, not what they buy.

# COMMAND ----------

# DBTITLE 1,Payment method by half
# Does payment method influence basket value? (non-factor check)

pay_g = tx_sales.groupby(["half", "payment_method"]).agg(
    transactions=("transaction_id", "nunique"),
    total_sales=("basket_value_zar", "sum"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
).reset_index()

pay = pay_g.pivot(index="payment_method", columns="half")
pay.columns = [f"{m}_{h.replace(' ', '_')}" for m, h in pay.columns]
pay = pay.reset_index()
pay["share_H2_pct"] = (pay["transactions_Second_Half"] / pay["transactions_Second_Half"].sum() * 100).round(1)
pay["basket_change_pct"] = ((pay["avg_basket_Second_Half"] - pay["avg_basket_First_Half"]) / pay["avg_basket_First_Half"] * 100).round(1)
pay["items_change"] = (pay["avg_items_Second_Half"] - pay["avg_items_First_Half"]).round(2)

display(pay[["payment_method", "transactions_First_Half", "transactions_Second_Half", "share_H2_pct",
              "avg_basket_First_Half", "avg_basket_Second_Half", "basket_change_pct",
              "avg_items_First_Half", "avg_items_Second_Half", "items_change"]])

# Small-basket mix by method (full year): is any method skewed toward small trips?
small_mix = tx_sales.assign(small=tx_sales["num_items"] <= 5).groupby("payment_method")["small"].mean().mul(100).round(1)
print("Share of each method's transactions that are 1-5 item baskets (%):")
print(small_mix.to_string())

# COMMAND ----------

# DBTITLE 1,Competitor timing
# MAGIC %md
# MAGIC ## Competitor timing: the smoking gun
# MAGIC
# MAGIC All 12 nearby competitors opened between 2025-08-01 and 2025-10-15 — all in the second half of the year. Before they existed, the two store groups had virtually identical baskets (R290.79 vs R289.65 — just R1.14 apart); after, competitor-exposed stores lost more than twice as much basket value (−15.8% vs −7.2%). The divergence starts exactly when the competitors open.

# COMMAND ----------

# DBTITLE 1,Competitor opening timing
# Competitor-opening timing: when did the 12 nearby competitors actually open?
comp_dates = pd.to_datetime(stores[stores["has_nearby_competitor"] == "Yes"]["competitor_open_date"])
print("Competitor open dates (12 stores):")
print(comp_dates.dt.strftime("%Y-%m-%d").sort_values().to_string())
print(f"\nRange: {comp_dates.min().date()} to {comp_dates.max().date()} — all in the second half of 2025")

# Before the competitors existed, the two store groups had virtually identical baskets
cb = tx_sales.groupby(["half", "has_nearby_competitor"]).agg(
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
).reset_index()

wc = cb.pivot(index="has_nearby_competitor", columns="half")
wc.columns = [f"{m}_{h.replace(' ', '_')}" for m, h in wc.columns]
wc = wc.reset_index()
wc["basket_change_pct"] = ((wc["avg_basket_Second_Half"] - wc["avg_basket_First_Half"]) / wc["avg_basket_First_Half"] * 100).round(1)
wc["items_change"] = (wc["avg_items_Second_Half"] - wc["avg_items_First_Half"]).round(2)

display(wc[["has_nearby_competitor", "avg_basket_First_Half", "avg_basket_Second_Half", "basket_change_pct",
            "avg_items_First_Half", "avg_items_Second_Half", "items_change"]])

# COMMAND ----------

# DBTITLE 1,Stockout-day impact
# MAGIC %md
# MAGIC ## Stockout days: baskets shrink on the spot
# MAGIC
# MAGIC At the 6 stockout-affected stores, second-half baskets on stockout days average R232.24 / 11.30 items vs R263.68 / 12.87 on normal days — an extra −11.9% basket-value dip exactly when shelves are empty. The mechanism is not more tiny trips (1–5-item share ~39% either way): the whole basket shrinks by about an item and a half, consistent with shoppers skipping the out-of-stock Household Cleaning category. Even these stores' normal days run below their first-half baseline of 14.53 items — the stockout day adds a further dip on top of the general decline.

# COMMAND ----------

# DBTITLE 1,Stockout day vs normal day
# Are baskets smaller on stockout days? Like-for-like: same 6 stores, second half
so_days = stockouts[["store_id", "date"]].drop_duplicates()
print("Distinct store-days with stockouts:", len(so_days), "across", so_days["store_id"].nunique(), "stores")

# Flag every transaction at an affected store on a day that store had a stockout
tx_sales["txn_date"] = tx_sales["transaction_date"].dt.normalize()
tx = tx_sales.merge(so_days, left_on=["store_id", "txn_date"], right_on=["store_id", "date"], how="left")
tx["is_stockout_day"] = tx["date"].notna()

affected = tx[tx["store_id"].isin(so_days["store_id"])]

h1_items = affected.loc[affected["half"] == "First Half", "num_items"].mean()
h2 = affected[affected["half"] == "Second Half"]
stockout_day_cmp = h2.groupby("is_stockout_day").agg(
    transactions=("transaction_id", "nunique"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
    small_basket_pct=("num_items", lambda s: (s <= 5).mean() * 100),
).round(2)

print(f"\nSecond half at the {so_days['store_id'].nunique()} stockout-affected stores "
      f"(first-half baseline: {h1_items:.2f} items):")
display(stockout_day_cmp)

# COMMAND ----------

# DBTITLE 1,Monthly trend
# MAGIC %md
# MAGIC ## Monthly trend: value slides all year, traffic holds up
# MAGIC
# MAGIC Basket value falls in 10 of 11 month-over-month steps (May the only rise), sliding −17% from R299.80 in January to R248.60 in December, with items per basket down every single month (14.8 → 12.1). Transactions trend up (+6.8% monthly average in the second half vs the first, peaking in November), so sales drift down only −3.9% — with the trough month September (R1.40M), when the stockouts began. Note the slide started in the first half (−5.9% Jan→Jun): the second-half competitor openings and stockouts *accelerated* a decline already underway, with the steepest basket drops in July (−3.1%) and October (−3.5%, the month the last competitor wave opened).

# COMMAND ----------

# DBTITLE 1,Monthly trend table
# Monthly trend: sales, transactions, basket value, items (2025)
monthly_trend = tx_sales.groupby(tx_sales["transaction_date"].dt.to_period("M")).agg(
    transactions=("transaction_id", "nunique"),
    total_sales=("basket_value_zar", "sum"),
    avg_basket=("basket_value_zar", "mean"),
    avg_items=("num_items", "mean"),
).reset_index()

monthly_trend["month"] = monthly_trend["transaction_date"].dt.strftime("%b")
monthly_trend["sales_mom_pct"] = (monthly_trend["total_sales"].pct_change() * 100).round(1)
monthly_trend["txns_mom_pct"] = (monthly_trend["transactions"].pct_change() * 100).round(1)
monthly_trend["basket_mom_pct"] = (monthly_trend["avg_basket"].pct_change() * 100).round(1)

display(monthly_trend[["month", "transactions", "total_sales", "sales_mom_pct", "txns_mom_pct",
                       "avg_basket", "basket_mom_pct", "avg_items"]])

# COMMAND ----------

# DBTITLE 1,Monthly trend chart
# Chart: monthly sales vs transactions vs baskets (three panels, one x-axis)
import matplotlib.pyplot as plt

mt = monthly_trend.sort_values("transaction_date")

fig, axes = plt.subplots(3, 1, figsize=(10, 9), sharex=True)

# 1. Monthly sales (bars)
axes[0].bar(mt["month"], mt["total_sales"] / 1e6, color="#4c72b0")
axes[0].set_ylabel("Sales (R millions)")
axes[0].set_title("Monthly sales, transactions and basket value — 2025")

# 2. Transactions (line)
axes[1].plot(mt["month"], mt["transactions"], color="#55a868", marker="o")
axes[1].set_ylabel("Transactions")

# 3. Avg basket value (line)
axes[2].plot(mt["month"], mt["avg_basket"], color="#c44e52", marker="o")
axes[2].set_ylabel("Avg basket (R)")

# Highlight the second half: competitor openings (Aug-Oct) and stockouts (from Sep)
for ax in axes:
    ax.axvspan(5.5, 11.5, color="red", alpha=0.06)
axes[2].annotate("competitors open\nAug-Oct", xy=(8, 257), fontsize=8, color="gray", ha="center")
axes[2].annotate("stockouts\nfrom Sep", xy=(10.4, 265), fontsize=8, color="gray", ha="center")

plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Join the three cleaned tables
# MAGIC %md
# MAGIC ## Join the three cleaned tables
# MAGIC
# MAGIC The three cleaned tables — transactions (types parsed, 2025 only), stores (with `competitor_open_date` parsed to a date), and stockouts — joined into one analysis-ready table `merged_df`: one row per transaction (64,330 rows, no duplication), carrying the full store details and stockout context. The Power BI export below is built from this table.

# COMMAND ----------

# DBTITLE 1,Three-table join
# Join the three cleaned tables: transactions + stores + stockouts -> merged_df

# 1) Transactions (already cleaned: types parsed, 2025 only) + store details
merged_df = transactions[["transaction_id", "store_id", "transaction_date", "day_of_week",
                          "customer_id", "is_loyalty_member", "num_items", "basket_value_zar",
                          "payment_method"]].merge(
    stores[["store_id", "store_name", "province", "store_format", "floor_area_sqm",
            "opened_year", "region_manager", "has_nearby_competitor", "competitor_open_date"]],
    on="store_id", how="left"
)

# 2) Clean the joined store columns: parse the date, add calendar + competitor context
merged_df["competitor_open_date"] = pd.to_datetime(merged_df["competitor_open_date"])
merged_df["year"] = merged_df["transaction_date"].dt.year
merged_df["month_start"] = merged_df["transaction_date"].dt.to_period("M").dt.to_timestamp()
merged_df["half"] = np.where(merged_df["transaction_date"].dt.month <= 6, "First Half", "Second Half")
merged_df["competitor_opened"] = (merged_df["competitor_open_date"] <= merged_df["transaction_date"]).fillna(False).astype(int)

# 3) Stockouts: an is_stockout_day flag (that store had a stockout that day) + store totals
so_days = stockouts[["store_id", "date"]].drop_duplicates()
so_days["is_stockout_day"] = 1
merged_df["txn_day"] = merged_df["transaction_date"].dt.normalize()
merged_df = merged_df.merge(so_days, left_on=["store_id", "txn_day"], right_on=["store_id", "date"], how="left")
merged_df["is_stockout_day"] = merged_df["is_stockout_day"].fillna(0).astype(int)
merged_df = merged_df.drop(columns=["txn_day", "date"])

store_so = stockouts.groupby("store_id").agg(
    stockout_events_total=("stockout_id", "nunique"),
    stockout_hours_lost_total=("duration_hours", "sum"),
).reset_index()
merged_df = merged_df.merge(store_so, on="store_id", how="left")
merged_df[["stockout_events_total", "stockout_hours_lost_total"]] = merged_df[["stockout_events_total", "stockout_hours_lost_total"]].fillna(0)

print(f"Merged: {len(merged_df):,} rows (source transactions: {len(transactions):,}) — the join added no duplicate rows")
print(f"Stockout context on {merged_df.loc[merged_df['stockout_events_total'] > 0, 'store_id'].nunique()} stores | stockout-day transactions: {merged_df['is_stockout_day'].sum():.0f}")
display(merged_df.head(10))

# COMMAND ----------

# DBTITLE 1,Power BI export
# MAGIC %md
# MAGIC ## Power BI export: the three tables joined, one row per transaction
# MAGIC
# MAGIC All three source tables joined into one flat detail table — every one of the 64,330 transactions carries its store details (name, province, format, floor area, manager, competitor exposure and opening date), a `competitor_opened` flag for whether the competitor had opened by that transaction, stockout context (an `is_stockout_day` flag for transactions on days that store had a stockout, plus the store's total stockout events and hours lost), and calendar fields (`year`, `month_start`, `half`). No pre-aggregation — Power BI can build every analysis visual from this one table. Saved as a Unity Catalog table and a downloadable CSV.

# COMMAND ----------

# DBTITLE 1,Export joined table
# Export the merged table (built in the "Join the three cleaned tables" cell above)
joined_df = merged_df.copy()

# Final column order (Power BI-friendly dates)
joined_df = joined_df[[
    "transaction_id", "transaction_date", "year", "month_start", "half", "day_of_week",
    "store_id", "store_name", "province", "store_format", "floor_area_sqm",
    "opened_year", "region_manager", "has_nearby_competitor", "competitor_open_date", "competitor_opened",
    "is_stockout_day", "stockout_events_total", "stockout_hours_lost_total",
    "customer_id", "is_loyalty_member", "num_items", "basket_value_zar", "payment_method",
]].sort_values(["store_id", "transaction_date"]).reset_index(drop=True)
joined_df["transaction_date"] = joined_df["transaction_date"].dt.date
joined_df["month_start"] = joined_df["month_start"].dt.date
joined_df["competitor_open_date"] = joined_df["competitor_open_date"].dt.date

print(f"Joined table: {len(joined_df)} rows x {len(joined_df.columns)} columns")
print(f"Check — transactions: {joined_df['transaction_id'].nunique():,.0f} (source: {transactions['transaction_id'].nunique():,})")
print(f"Check — stockout-day transactions: {joined_df['is_stockout_day'].sum():.0f} | stockout stores: {joined_df.loc[joined_df['stockout_events_total'] > 0, 'store_id'].nunique()}")

# 1) Save as a Unity Catalog table (Power BI can connect via the Databricks connector)
# Drop first: Unity Catalog ACLs block in-place schema evolution — the table is regenerable.
joined_spark = spark.createDataFrame(joined_df)
spark.sql("DROP TABLE IF EXISTS freshmart_catalog.freshmart_schema.freshmart_transactions_joined")
joined_spark.write.mode("overwrite").saveAsTable("freshmart_catalog.freshmart_schema.freshmart_transactions_joined")

# 2) Also export a single downloadable CSV into a volume (for direct upload)
csv_dir = "/Volumes/freshmart_catalog/freshmart_schema/powerbi_export/freshmart_transactions_joined_parts"
joined_spark.coalesce(1).write.format("csv").option("header", "true").mode("overwrite").save(csv_dir)
part_file = [f.path for f in dbutils.fs.ls(csv_dir) if f.path.endswith(".csv")][0]
dbutils.fs.cp(part_file, "/Volumes/freshmart_catalog/freshmart_schema/powerbi_export/freshmart_transactions_joined.csv")
dbutils.fs.rm(csv_dir, True)

print("\nSaved:")
print("- Table: freshmart_catalog.freshmart_schema.freshmart_transactions_joined")
print("- CSV:   /Volumes/freshmart_catalog/freshmart_schema/powerbi_export/freshmart_transactions_joined.csv")
display(joined_df.head(12))

# COMMAND ----------

# DBTITLE 1,Full three-table join in Python
# MAGIC %md
# MAGIC ## Full three-table join in Python (PySpark)
# MAGIC
# MAGIC The same three-table join expressed entirely in Python with the PySpark DataFrame API — no SQL: each source table is read with `spark.read.table`, date strings are parsed with `to_date`, the tables are combined with `.join(..., "left")`, and the derived fields (`year`, `month_start`, `half`, `competitor_opened`, `is_stockout_day`) are added with `withColumn`. Left joins keep every one of the 64,330 transactions — no row duplication — and the result is saved back to the catalog as the table `freshmart_transactions_full`, queryable like any other table.

# COMMAND ----------

# DBTITLE 1,Full three-table join (PySpark)
# Full join of the three tables:
# transactions + stores + stockouts -> one table, saved back to the catalog
from pyspark.sql import functions as F

src = "freshmart_catalog.freshmart_schema."

# Read each source table and parse its date strings to real dates
tx = spark.read.table(src + "transactions_fresh_mart_dataset_1_1") \
    .withColumn("transaction_date", F.to_date("transaction_date", "yyyy-MM-dd"))

st = spark.read.table(src + "stores_fresh_mart_dataset_1_3") \
    .withColumn("competitor_open_date", F.to_date("competitor_open_date", "yyyy-MM-dd"))

so = spark.read.table(src + "stockouts_fresh_mart_dataset_1_3") \
    .withColumn("date", F.to_date("date", "yyyy-MM-dd"))

# Stockout context: one row per store-day that had a stockout, plus per-store totals
so_days = so.select("store_id", F.col("date").alias("stockout_date")).distinct() \
    .withColumn("is_stockout_day", F.lit(1)) \
    .withColumnRenamed("store_id", "so_store_id")

so_totals = so.groupBy("store_id").agg(
    F.count_distinct("stockout_id").alias("stockout_events_total"),
    F.sum("duration_hours").alias("stockout_hours_lost_total"),
)

# Join everything onto the transactions (left joins keep every transaction — no row duplication)
full = (
    tx.join(st, "store_id", "left")
      .join(so_days,
            (F.col("store_id") == F.col("so_store_id")) &
            (F.col("transaction_date") == F.col("stockout_date")),
            "left")
      .drop("so_store_id", "stockout_date")
      .join(so_totals, "store_id", "left")
)

# Derived fields: calendar + competitor + stockout flags (fill gaps with 0)
full = (
    full.withColumn("year", F.year("transaction_date"))
        .withColumn("month_start", F.trunc("transaction_date", "month"))
        .withColumn("half", F.when(F.month("transaction_date") <= 6, "First Half").otherwise("Second Half"))
        .withColumn("competitor_opened",
                    F.when(F.col("competitor_open_date") <= F.col("transaction_date"), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("is_stockout_day", F.coalesce("is_stockout_day", F.lit(0)))
        .withColumn("stockout_events_total", F.coalesce("stockout_events_total", F.lit(0)))
        .withColumn("stockout_hours_lost_total", F.coalesce("stockout_hours_lost_total", F.lit(0)))
)

full_table = full.select(
    "transaction_id", "transaction_date", "year", "month_start", "half", "day_of_week",
    "store_id", "store_name", "province", "store_format", "floor_area_sqm",
    "opened_year", "region_manager", "has_nearby_competitor", "competitor_open_date", "competitor_opened",
    "is_stockout_day", "stockout_events_total", "stockout_hours_lost_total",
    "customer_id", "is_loyalty_member", "num_items", "basket_value_zar", "payment_method",
)

# Checks: the joins must not multiply rows, and totals must match the notebook's numbers
full_table.agg(
    F.count("*").alias("rows"),
    F.countDistinct("transaction_id").alias("distinct_txns"),
    F.round(F.sum("basket_value_zar"), 2).alias("total_sales"),
    F.sum("is_stockout_day").alias("stockout_day_txns"),
).show()

# Save as a catalog table (drop first: the table is regenerable)
spark.sql("DROP TABLE IF EXISTS " + src + "freshmart_transactions_full")
full_table.write.mode("overwrite").saveAsTable(src + "freshmart_transactions_full")
print("Saved table: freshmart_catalog.freshmart_schema.freshmart_transactions_full")
display(full_table)

# COMMAND ----------

# DBTITLE 1,Executive summary
# MAGIC %md
# MAGIC # Executive summary
# MAGIC
# MAGIC **The headline:** Second-half 2025 sales fell from R9.02M to R8.67M even though customer visits *increased* (31,109 → 33,221 transactions). Average basket value dropped 9.97% (R290.01 → R261.10), driven entirely by fewer items per basket (14.22 → 12.72, −10.5%) — **not by pricing**, which stayed flat (R21.49 → R21.83 per item). Customers still come; they just leave with emptier baskets.
# MAGIC
# MAGIC **What's driving it — two confirmed drivers, one ruled out:**
# MAGIC
# MAGIC * **Competitor exposure (primary):** all 12 nearby competitors opened between August and October 2025 — second-half arrivals. Before they existed the two store groups had identical baskets (R290.79 vs R289.65); after, competitor stores lost items at −16.9% vs −7.5% elsewhere and basket value at −15.8% vs −7.2%, with sales falling −9.3% on average vs −1.2% for the rest.
# MAGIC * **Stockouts (secondary):** all 119 stockout events (903 lost hours) hit in the second half, Sep–Dec, and every one was in Household Cleaning. The 6 high-stockout stores declined −12.9% in items vs −10.2% at the rest — the decline starts exactly when the stockouts start.
# MAGIC * **Pricing (ruled out):** price per item was essentially unchanged across both halves.
# MAGIC
# MAGIC **Where it hurts most:**
# MAGIC
# MAGIC * **Gauteng** leads the decline (−5.4% sales, −1.76 items, −11.6% basket value) with the most exposure on both drivers — 7 of the 12 competitor stores and 46 stockout events. KwaZulu-Natal has the most stockouts (54) but the mildest decline (−3.2%); Western Cape is in between (−2.0%).
# MAGIC * **Worst stores:** Durban 4 (−19.3%) and Durban 5 (−18.2%) — competitor-exposed Express stores — plus the stockout-hit George 1 (19 events), Benoni 5 (22), Durban 7 (21), and Pretoria 3 (24). 28 of 42 stores declined.
# MAGIC * **Casual shoppers are the flight risk:** non-loyalty customers cut items −13.0% vs −7.6% for loyalty members, and basket value −12.3% vs −7.0% — loyalty insulation is real but not complete.
# MAGIC * **Format note:** Express stores earn roughly 2× sales per sqm of Large/Medium formats (R194.61 vs ~R92–97 in the first half) — yet the two steepest decliners are KZN Express stores, so the format's strength is being eroded where competitors are near.
# MAGIC
# MAGIC **What to do:** restore Household Cleaning availability from September levels (eliminating the 903 lost shelf-hours), prioritise the 6 high-stockout stores and the 12 competitor-exposed stores — especially KZN Express — and lean on the loyalty program, since loyalty members held their baskets far better than casual shoppers.

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------


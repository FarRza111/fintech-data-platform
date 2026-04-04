# Databricks notebook source
# setup/seed_data.py
# Run this ONCE to generate synthetic fintech raw data in raw.fintech.*
# Requirements: runs on Databricks (uses spark)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
import random
import uuid
from datetime import datetime, timedelta, date

spark = SparkSession.builder.getOrCreate()

# ── Config ───────────────────────────────────────────────────────────────────
CATALOG = "raw"
SCHEMA  = "fintech"
SEED    = 42
random.seed(SEED)

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"Target: {CATALOG}.{SCHEMA}")


# ── Helpers ───────────────────────────────────────────────────────────────────
def rand_date(start_year=2020, end_year=2024):
    start = date(start_year, 1, 1)
    end   = date(end_year, 12, 31)
    return start + timedelta(days=random.randint(0, (end - start).days))

def rand_ts(start_year=2023, end_year=2024):
    d = rand_date(start_year, end_year)
    return datetime(d.year, d.month, d.day,
                    random.randint(0, 23), random.randint(0, 59), random.randint(0, 59))


# ── 1. Customers (1,000 rows) ─────────────────────────────────────────────────
print("Generating customers...")

first_names = ["Fariz","Ali","Sara","Omar","Leila","John","Maria","James","Elena","Ahmed",
               "Sophie","Lucas","Aisha","Daniel","Fatima","Michael","Zara","David","Nour","Emma"]
last_names  = ["Rzayev","Mammadov","Smith","Johnson","Williams","Brown","Jones","Garcia",
               "Miller","Davis","Wilson","Moore","Taylor","Anderson","Thomas","Jackson"]
cities      = ["London","New York","Dubai","Berlin","Paris","Toronto","Singapore","Amsterdam"]
countries   = ["UK","US","UAE","DE","FR","CA","SG","NL"]
kyc_tiers   = ["BASIC","STANDARD","PREMIUM","PRIVATE_BANKING"]
emp_statuses= ["EMPLOYED","SELF_EMPLOYED","UNEMPLOYED","RETIRED"]

customers = []
customer_ids = [f"CUST{str(i).zfill(6)}" for i in range(1, 1001)]

for cid in customer_ids:
    city_idx = random.randint(0, len(cities)-1)
    dob = rand_date(1960, 2000)
    customers.append((
        cid,
        random.choice(first_names),
        random.choice(last_names),
        f"{cid.lower()}@fintech.io",
        f"+{random.randint(1,99)}{random.randint(100000000,999999999)}",
        dob.isoformat(),
        f"{random.randint(1,999)} {random.choice(['Main St','Oak Ave','Park Rd','High St'])}",
        cities[city_idx],
        countries[city_idx],
        random.choice(["VERIFIED","PENDING","REJECTED","EXPIRED"]),
        random.choice(kyc_tiers),
        float(random.randint(25000, 500000)),
        random.choice(emp_statuses),
        rand_ts(2020, 2022).isoformat(),
        rand_ts(2023, 2024).isoformat(),
    ))

customer_schema = StructType([
    StructField("customer_id",        StringType()),
    StructField("first_name",         StringType()),
    StructField("last_name",          StringType()),
    StructField("email",              StringType()),
    StructField("phone",              StringType()),
    StructField("date_of_birth",      StringType()),
    StructField("address",            StringType()),
    StructField("city",               StringType()),
    StructField("country",            StringType()),
    StructField("kyc_status",         StringType()),
    StructField("kyc_tier",           StringType()),
    StructField("annual_income",      DoubleType()),
    StructField("employment_status",  StringType()),
    StructField("created_at",         StringType()),
    StructField("updated_at",         StringType()),
])

spark.createDataFrame(customers, schema=customer_schema) \
     .write.format("delta").mode("overwrite") \
     .saveAsTable(f"{CATALOG}.{SCHEMA}.customers")
print(f"  ✓ customers: {len(customers)} rows")


# ── 2. Accounts (2,500 rows) ──────────────────────────────────────────────────
print("Generating accounts...")

account_types   = ["CHECKING","SAVINGS","CREDIT","INVESTMENT"]
account_statuses= ["ACTIVE","INACTIVE","FROZEN","CLOSED"]
currencies      = ["USD","EUR","GBP","AED","SGD"]

accounts = []
account_ids = []
for i in range(1, 2501):
    aid = f"ACC{str(i).zfill(7)}"
    account_ids.append(aid)
    atype = random.choice(account_types)
    accounts.append((
        aid,
        random.choice(customer_ids),
        atype,
        random.choice(account_statuses),
        round(random.uniform(-5000, 250000), 2),
        round(random.uniform(5000, 50000), 2) if atype == "CREDIT" else None,
        random.choice(currencies),
        rand_date(2018, 2023).isoformat(),
        rand_date(2023, 2024).isoformat(),
    ))

account_schema = StructType([
    StructField("account_id",     StringType()),
    StructField("customer_id",    StringType()),
    StructField("account_type",   StringType()),
    StructField("status",         StringType()),
    StructField("balance",        DoubleType()),
    StructField("credit_limit",   DoubleType()),
    StructField("currency",       StringType()),
    StructField("opened_date",    StringType()),
    StructField("last_activity_date", StringType()),
])

spark.createDataFrame(accounts, schema=account_schema) \
     .write.format("delta").mode("overwrite") \
     .saveAsTable(f"{CATALOG}.{SCHEMA}.accounts")
print(f"  ✓ accounts: {len(accounts)} rows")


# ── 3. Transactions (50,000 rows) ─────────────────────────────────────────────
print("Generating transactions...")

merchants = ["Amazon","Uber","Netflix","Starbucks","Apple","Spotify","Shell","Tesco",
             "H&M","Zara","McDonald's","IKEA","Airbnb","Booking.com","Steam"]
merchant_cats = ["E-COMMERCE","TRANSPORT","ENTERTAINMENT","FOOD_BEVERAGE","TECHNOLOGY",
                 "FUEL","GROCERY","RETAIL","ACCOMMODATION","GAMING"]
tx_types  = ["DEBIT","CREDIT"]
tx_statuses = ["COMPLETED","PENDING","FAILED","REVERSED"]
channels  = ["MOBILE","WEB","ATM","BRANCH","POS"]

transactions = []
for i in range(1, 50001):
    m_idx = random.randint(0, len(merchants)-1)
    transactions.append((
        f"TXN{str(i).zfill(8)}",
        random.choice(account_ids),
        random.choice(customer_ids),
        round(random.uniform(0.5, 15000), 2),
        random.choice(tx_types),
        merchants[m_idx],
        merchant_cats[min(m_idx, len(merchant_cats)-1)],
        random.choice(["US","UK","DE","FR","UAE","SG","CA"]),
        rand_ts(2023, 2024).isoformat(),
        random.choice(tx_statuses),
        random.choice(channels),
        f"Payment to {merchants[m_idx]}",
    ))

transaction_schema = StructType([
    StructField("transaction_id",      StringType()),
    StructField("account_id",          StringType()),
    StructField("customer_id",         StringType()),
    StructField("amount",              DoubleType()),
    StructField("transaction_type",    StringType()),
    StructField("merchant_name",       StringType()),
    StructField("merchant_category",   StringType()),
    StructField("merchant_country",    StringType()),
    StructField("transaction_date",    StringType()),
    StructField("status",              StringType()),
    StructField("channel",             StringType()),
    StructField("description",         StringType()),
])

spark.createDataFrame(transactions, schema=transaction_schema) \
     .write.format("delta").mode("overwrite") \
     .saveAsTable(f"{CATALOG}.{SCHEMA}.transactions")
print(f"  ✓ transactions: {len(transactions)} rows")


# ── 4. Fraud Signals (5,000 rows) ─────────────────────────────────────────────
print("Generating fraud signals...")

signal_types = ["VELOCITY_CHECK","GEOLOCATION_ANOMALY","DEVICE_FINGERPRINT",
                "AMOUNT_ANOMALY","MERCHANT_BLACKLIST","PATTERN_MATCH"]
tx_sample = [t[0] for t in random.sample(transactions, 5000)]

fraud_signals = []
for i, txn_id in enumerate(tx_sample):
    fraud_signals.append((
        f"SIG{str(i+1).zfill(7)}",
        txn_id,
        random.choice(customer_ids),
        random.choice(signal_types),
        round(random.uniform(0.0, 1.0), 4),
        rand_ts(2023, 2024).isoformat(),
        f"fraud-model-v{random.choice(['1.0','1.1','2.0','2.1'])}",
        f'{{"velocity_1h": {random.randint(1,20)}, "avg_amount": {round(random.uniform(10,500),2)}}}',
    ))

fraud_schema = StructType([
    StructField("signal_id",       StringType()),
    StructField("transaction_id",  StringType()),
    StructField("customer_id",     StringType()),
    StructField("signal_type",     StringType()),
    StructField("risk_score",      DoubleType()),
    StructField("signal_timestamp",StringType()),
    StructField("model_version",   StringType()),
    StructField("features_json",   StringType()),
])

spark.createDataFrame(fraud_signals, schema=fraud_schema) \
     .write.format("delta").mode("overwrite") \
     .saveAsTable(f"{CATALOG}.{SCHEMA}.fraud_signals")
print(f"  ✓ fraud_signals: {len(fraud_signals)} rows")


# ── 5. App Events (20,000 rows) ───────────────────────────────────────────────
print("Generating app events...")

event_types   = ["LOGIN","LOGOUT","VIEW_BALANCE","INITIATE_TRANSFER","COMPLETE_TRANSFER",
                 "VIEW_STATEMENT","APPLY_LOAN","UPDATE_PROFILE","ENABLE_2FA","VIEW_CARD"]
device_types  = ["iOS","Android","Web"]
os_versions   = ["iOS 17.2","iOS 16.5","Android 14","Android 13","Chrome 120","Safari 17"]

app_events = []
for i in range(1, 20001):
    app_events.append((
        f"EVT{str(i).zfill(8)}",
        random.choice(customer_ids),
        f"SESS{str(random.randint(1, 5000)).zfill(6)}",
        random.choice(event_types),
        rand_ts(2023, 2024).isoformat(),
        random.choice(device_types),
        random.choice(os_versions),
        f"v{random.randint(3,5)}.{random.randint(0,9)}.{random.randint(0,9)}",
        f'{{"screen": "{random.choice(["home","dashboard","transfers","cards"])}", '
        f'"duration_ms": {random.randint(100,5000)}}}',
    ))

app_event_schema = StructType([
    StructField("event_id",        StringType()),
    StructField("customer_id",     StringType()),
    StructField("session_id",      StringType()),
    StructField("event_type",      StringType()),
    StructField("event_timestamp", StringType()),
    StructField("device_type",     StringType()),
    StructField("os_version",      StringType()),
    StructField("app_version",     StringType()),
    StructField("properties_json", StringType()),
])

spark.createDataFrame(app_events, schema=app_event_schema) \
     .write.format("delta").mode("overwrite") \
     .saveAsTable(f"{CATALOG}.{SCHEMA}.app_events")
print(f"  ✓ app_events: {len(app_events)} rows")


# ── 6. Loan Applications (500 rows) ───────────────────────────────────────────
print("Generating loan applications...")

loan_types    = ["PERSONAL","MORTGAGE","AUTO","STUDENT","BUSINESS","CREDIT_LINE"]
loan_purposes = ["HOME_IMPROVEMENT","DEBT_CONSOLIDATION","VEHICLE_PURCHASE",
                 "EDUCATION","BUSINESS_EXPANSION","VACATION","MEDICAL","OTHER"]
loan_statuses = ["SUBMITTED","UNDER_REVIEW","APPROVED","REJECTED","WITHDRAWN","DISBURSED"]

loan_apps = []
for i in range(1, 501):
    loan_apps.append((
        f"LOAN{str(i).zfill(6)}",
        random.choice(customer_ids),
        random.choice(loan_types),
        round(random.uniform(5000, 500000), 2),
        random.choice([12, 24, 36, 48, 60, 84, 120, 240, 360]),
        random.choice(loan_purposes),
        rand_date(2023, 2024).isoformat(),
        random.choice(loan_statuses),
        random.randint(550, 850),
        round(random.uniform(3.5, 18.9), 2),
    ))

loan_schema = StructType([
    StructField("application_id",       StringType()),
    StructField("customer_id",          StringType()),
    StructField("loan_type",            StringType()),
    StructField("requested_amount",     DoubleType()),
    StructField("requested_term_months",IntegerType()),
    StructField("purpose",              StringType()),
    StructField("application_date",     StringType()),
    StructField("status",               StringType()),
    StructField("credit_score",         IntegerType()),
    StructField("interest_rate_offered",DoubleType()),
])

spark.createDataFrame(loan_apps, schema=loan_schema) \
     .write.format("delta").mode("overwrite") \
     .saveAsTable(f"{CATALOG}.{SCHEMA}.loan_applications")
print(f"  ✓ loan_applications: {len(loan_apps)} rows")


# ── Summary ───────────────────────────────────────────────────────────────────
print("\n=== Seed Data Complete ===")
for tbl in ["customers","accounts","transactions","fraud_signals","app_events","loan_applications"]:
    count = spark.table(f"{CATALOG}.{SCHEMA}.{tbl}").count()
    print(f"  raw.fintech.{tbl}: {count:,} rows")

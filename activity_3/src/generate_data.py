
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pathlib import Path

spark = (
    SparkSession.builder
    .appName("GenerateClaimsData")
    .master("local[*]")
    .getOrCreate()
)

claims_data = [
    (101, 1, 501, "2026-01-10", 500.0, "APPROVED", "2026-01-11"),
    (102, 1, 502, "2026-01-15", 800.0, "APPROVED", "2026-01-16"),
    (103, 2, 501, "2026-01-20", 300.0, "REJECTED", "2026-01-21"),
    (104, 3, 503, "2026-02-05", 1200.0, "APPROVED", "2026-02-06"),
    (105, 2, 502, "2026-02-10", 450.0, "APPROVED", "2026-02-11"),
    (106, 4, 504, "2026-02-15", 700.0, "PENDING", "2026-02-16"),
    (107, 1, 501, "2026-01-10", 550.0, "APPROVED", "2026-01-12"),
    (108, 5, 505, "2026-03-01", None, "APPROVED", "2026-03-02"),
    (109, 99, 501, "2026-03-05", 600.0, "APPROVED", "2026-03-06"),
    (110, 3, 999, "2026-03-10", 900.0, "APPROVED", "2026-03-11"),
    (111, 1, 502, "2026-03-12", 800.0, "APPROVED", "2026-03-13"),
]

members_data = [
    (1, "Alice", 34, "F"),
    (2, "Bob", 45, "M"),
    (3, "Charlie", 29, "M"),
    (4, "David", 51, "M"),
    (5, "Eva", 38, "F"),
]

providers_data = [
    (501, "City Hospital", "Delhi"),
    (502, "Apollo Clinic", "Noida"),
    (503, "Max Healthcare", "Delhi"),
    (504, "Care Hospital", "Gurgaon"),
    (505, "Medanta", "Gurgaon"),
]

claims_schema = """
claim_id INT,
member_id INT,
provider_id INT,
claim_date STRING,
claim_amount DOUBLE,
status STRING,
updated_at STRING
"""

members_schema = """
member_id INT,
member_name STRING,
age INT,
gender STRING
"""

providers_schema = """
provider_id INT,
provider_name STRING,
city STRING
"""

claims_df = spark.createDataFrame(claims_data, claims_schema)
members_df = spark.createDataFrame(members_data, members_schema)
providers_df = spark.createDataFrame(providers_data, providers_schema)

Path("data").mkdir(exist_ok=True)

# claims_df.write.mode("overwrite").parquet("data/claims")
# members_df.write.mode("overwrite").parquet("data/members")
# providers_df.write.mode("overwrite").parquet("data/providers")
claims_df.toPandas().to_csv("data/claims.csv", index=False)
members_df.toPandas().to_csv("data/members.csv", index=False)
providers_df.toPandas().to_csv("data/providers.csv", index=False)


print("Synthetic healthcare data generated successfully")

spark.stop()

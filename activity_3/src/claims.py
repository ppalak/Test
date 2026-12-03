
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, row_number, to_date, to_timestamp,
    date_format, count, sum as spark_sum,
    when, lit, concat_ws, broadcast
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, IntegerType,
    DoubleType, StringType
)

from pyspark.sql import functions as F
# from pyspark.sql.window import Window
# from pyspark.sql.functions import broadcast

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = DATA_DIR / "output"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


spark = (
    SparkSession.builder
    .appName("HealthcareClaimsPipeline")
    .master("local[*]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# --------------------------------------------------
# 2. DEFINE SCHEMAS
# --------------------------------------------------

claims_schema = StructType([
    StructField("claim_id", IntegerType(), True),
    StructField("member_id", IntegerType(), True),
    StructField("provider_id", IntegerType(), True),
    StructField("claim_date", StringType(), True),
    StructField("claim_amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("updated_at", StringType(), True)
])

members_schema = StructType([
    StructField("member_id", IntegerType(), True),
    StructField("member_name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("gender", StringType(), True)
])

providers_schema = StructType([
    StructField("provider_id", IntegerType(), True),
    StructField("provider_name", StringType(), True),
    StructField("city", StringType(), True)
])


# --------------------------------------------------
# 3. BRONZE - RAW INGESTION
# --------------------------------------------------

def read_sources():

    claims = (
        spark.read
        .option("header", True)
        .schema(claims_schema)
        .csv(str(DATA_DIR / "claims.csv"))
    )

    members = (
        spark.read
        .option("header", True)
        .schema(members_schema)
        .csv(str(DATA_DIR / "members.csv"))
    )

    providers = (
        spark.read
        .option("header", True)
        .schema(providers_schema)
        .csv(str(DATA_DIR / "providers.csv"))
    )

    return claims, members, providers


def bronze_layer(claims, members, providers):

    print("\n--- BRONZE LAYER ---")

    print("Claims:", claims.count())
    print("Members:", members.count())
    print("Providers:", providers.count())

    # Preserve source records in the Bronze layer.
    return claims, members, providers


# --------------------------------------------------
# 4. HELPER - DATA QUALITY REASONS
# --------------------------------------------------

def add_rejection_reason(df, checks):

    # Each check is a condition and its rejection message.
    reason_columns = [
        when(condition, lit(message))
        for condition, message in checks
    ]

    return df.withColumn(
        "rejection_reason",
        concat_ws("; ", *reason_columns)
    )


# --------------------------------------------------
# 5. SILVER - CLEANING AND DEDUPLICATION
# --------------------------------------------------

def silver_layer(claims, members, providers):
    print("\n--- SILVER LAYER ---")

    # 1. Parse dates and timestamps
    claims = (
        claims
        .withColumn(
            "claim_date_parsed",
            F.to_date(F.col("claim_date"), "yyyy-MM-dd")
        )
        .withColumn(
            "updated_at_parsed",
            F.to_timestamp(F.col("updated_at"))
        )
    )

    # 2. Separate records that cannot participate in deduplication
    identity_checks = [
        (F.col("claim_id").isNull(), "Missing claim_id"),
        (F.col("updated_at_parsed").isNull(), "Invalid or missing updated_at")
    ]

    identity_invalid = add_rejection_reason(
        claims,
        identity_checks
    )

    identity_invalid = identity_invalid.filter(
        F.col("rejection_reason") != ""
    )

    valid_for_dedup = claims.filter(
        F.col("claim_id").isNotNull() &
        F.col("updated_at_parsed").isNotNull()
    )

    # 3. Deduplicate by claim_id, keeping the latest updated_at
    window_spec = (
        Window
        .partitionBy("claim_id")
        .orderBy(F.col("updated_at_parsed").desc())
    )

    deduplicated = (
        valid_for_dedup
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    print(f"After deduplication: {deduplicated.count()}")

    # 4. Prepare dimension tables with renamed join keys
    members_dim = (
        members
        .select(
            F.col("member_id").alias("dim_member_id"),
            "member_name",
            "age",
            "gender"
        )
        .withColumn("member_found", F.lit(1))
    )

    providers_dim = (
        providers
        .select(
            F.col("provider_id").alias("dim_provider_id"),
            "provider_name",
            "city"
        )
        .withColumn("provider_found", F.lit(1))
    )

    # 5. Join claims with member and provider dimensions
    enriched = (
        deduplicated.alias("c")
        .join(
            broadcast(members_dim).alias("m"),
            F.col("c.member_id") == F.col("m.dim_member_id"),
            "left"
        )
        .join(
            broadcast(providers_dim).alias("p"),
            F.col("c.provider_id") == F.col("p.dim_provider_id"),
            "left"
        )
    )

    # 6. Validate business rules
    business_checks = [
        (F.col("c.member_id").isNull(), "Missing member_id"),
        (F.col("c.provider_id").isNull(), "Missing provider_id"),
        (F.col("c.claim_date_parsed").isNull(), "Invalid or missing claim_date"),
        (F.col("c.claim_amount").isNull(), "Missing claim_amount"),
        (F.col("c.claim_amount") < 0, "Negative claim_amount"),
        (
            F.col("c.status").isNull() |
            (~F.col("c.status").isin("APPROVED", "REJECTED", "PENDING")),
            "Invalid claim status"
        )
    ]

    # 7. Add missing dimension reference checks
    all_checks = business_checks + [
        (F.col("m.member_found").isNull(), "Member reference not found"),
        (F.col("p.provider_found").isNull(), "Provider reference not found")
    ]

    enriched = add_rejection_reason(enriched, all_checks)

    # 8. Split valid and invalid records
    invalid_after_join = enriched.filter(
        F.col("rejection_reason") != ""
    )

    clean_claims = (
        enriched
        .filter(F.col("rejection_reason") == "")
        .select(
            F.col("c.claim_id").alias("claim_id"),
            F.col("c.member_id").alias("member_id"),
            F.col("m.member_name").alias("member_name"),
            F.col("m.age").alias("member_age"),
            F.col("m.gender").alias("member_gender"),
            F.col("c.provider_id").alias("provider_id"),
            F.col("p.provider_name").alias("provider_name"),
            F.col("p.city").alias("provider_city"),
            F.col("c.claim_date_parsed").alias("claim_date"),
            F.col("c.claim_amount").alias("claim_amount"),
            F.col("c.status").alias("status"),
            F.col("c.updated_at_parsed").alias("updated_at")
        )
    )

    # 9. Combine all quarantined records
    invalid_claims = (
        identity_invalid
        .unionByName(
            invalid_after_join.select(identity_invalid.columns),
            allowMissingColumns=True
        )
    )

    print(f"Clean claims: {clean_claims.count()}")
    print(f"Invalid claims: {invalid_claims.count()}")

    return clean_claims, invalid_claims

# --------------------------------------------------
# 6. GOLD - BUSINESS AGGREGATIONS
# --------------------------------------------------

def gold_layer(clean_claims):

    print("\n--- GOLD LAYER ---")

    monthly_metrics = (
        clean_claims
        .withColumn(
            "month",
            date_format(col("claim_date"), "yyyy-MM")
        )
        .groupBy(
            "month",
            "provider_id",
            "provider_name",
            "provider_city"
        )
        .agg(
            count("*").alias("total_claims"),

            spark_sum(
                when(col("status") == "APPROVED", 1)
                .otherwise(0)
            ).alias("approved_claims"),

            spark_sum(
                when(col("status") == "APPROVED", col("claim_amount"))
                .otherwise(0.0)
            ).alias("approved_amount")
        )
    )

    return monthly_metrics


# --------------------------------------------------
# 7. DATA QUALITY SUMMARY
# --------------------------------------------------

def create_quality_summary(
    bronze_claims,
    clean_claims,
    invalid_claims,
    gold_metrics
):

    summary = [
        ("bronze", "claims", bronze_claims.count()),
        ("silver", "clean_claims", clean_claims.count()),
        ("silver", "invalid_claims", invalid_claims.count()),
        ("gold", "provider_monthly_metrics", gold_metrics.count())
    ]

    return spark.createDataFrame(
        summary,
        ["layer", "dataset", "record_count"]
    )


# --------------------------------------------------
# 8. OUTPUT
# --------------------------------------------------

def save_local_csv(df, filename):

    # Small-data workaround for Windows Hadoop filesystem issue.
    # Do not use toPandas() for large production datasets.
    output_path = OUTPUT_DIR / filename

    df.toPandas().to_csv(output_path, index=False)

    print(f"Saved: {output_path}")


# --------------------------------------------------
# 9. MAIN PIPELINE
# --------------------------------------------------

def main():

    claims, members, providers = read_sources()

    bronze_claims, bronze_members, bronze_providers = (
        bronze_layer(claims, members, providers)
    )

    clean_claims, invalid_claims = silver_layer(
        claims,
        members,
        providers
    )

    gold_metrics = gold_layer(clean_claims)

    quality_summary = create_quality_summary(
        bronze_claims,
        clean_claims,
        invalid_claims,
        gold_metrics
    )

    # Inspect results.
    print("\n--- CLEAN CLAIMS ---")
    clean_claims.show(truncate=False)

    print("\n--- INVALID CLAIMS ---")
    invalid_claims.show(truncate=False)

    print("\n--- GOLD METRICS ---")
    gold_metrics.orderBy("month", "provider_id").show(truncate=False)

    print("\n--- DATA QUALITY SUMMARY ---")
    quality_summary.show()

    # Save outputs.
    save_local_csv(clean_claims, "clean_claims.csv")
    save_local_csv(invalid_claims, "invalid_claims.csv")
    save_local_csv(gold_metrics, "provider_monthly_metrics.csv")
    save_local_csv(quality_summary, "data_quality_summary.csv")

    print("\nPipeline completed successfully!")

    spark.stop()


if __name__ == "__main__":
    main()

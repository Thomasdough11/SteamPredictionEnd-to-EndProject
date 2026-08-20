from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, BooleanType, LongType

@dp.materialized_view(
    name="silver_steam_games",
    comment="Cleaned and transformed Steam games data with quality checks",
    cluster_by=["release_year"]
)
@dp.expect_or_drop("valid_appid", "appid IS NOT NULL")
@dp.expect_or_drop("valid_name", "name IS NOT NULL AND LENGTH(TRIM(name)) > 0")
@dp.expect("valid_price", "price_launch >= 0 OR price_launch IS NULL")
@dp.expect("valid_reviews", "positive_reviews >= 0 AND negative_reviews >= 0")
@dp.expect_all({
    "valid_playtime": "avg_playtime_forever >= 0 OR avg_playtime_forever IS NULL",
    "valid_owners": "owners_high >= 0 OR owners_high IS NULL"
})
def silver_steam_games():
    """Clean and transform Steam games data with data quality validations."""
    df = spark.read.table("bronze_steam_games")
    
    return (
        df
        # Parse release_date to proper date type
        .withColumn(
            "release_date_parsed",
            F.try_to_date(F.col("release_date"), "d MMM, yyyy")
        )
        # Extract release year for partitioning/clustering
        .withColumn(
            "release_year",
            F.year(F.col("release_date_parsed"))
        )
        
        # Convert owners_low from string to numeric (removing commas if present)
        .withColumn(
            "owners_low_numeric",
            F.regexp_replace(F.col("owners_low"), ",", "").cast(LongType())
        )
        
        # Convert is_aaa from string to boolean
        .withColumn(
            "is_aaa_bool",
            F.when(F.lower(F.trim(F.col("is_aaa"))) == "true", True)
             .when(F.lower(F.trim(F.col("is_aaa"))) == "false", False)
             .otherwise(None).cast(BooleanType())
        )
        
        # Calculate total reviews and review score
        .withColumn(
            "total_reviews",
            F.coalesce(F.col("positive_reviews"), F.lit(0)) + 
            F.coalesce(F.col("negative_reviews"), F.lit(0))
        )
        .withColumn(
            "review_score",
            F.when(
                F.col("total_reviews") > 0,
                (F.col("positive_reviews") / F.col("total_reviews") * 100)
            ).otherwise(None)
        )
        
        # Clean developer and publisher strings (trim whitespace)
        .withColumn("developer_clean", F.trim(F.col("developer")))
        .withColumn("publisher_clean", F.trim(F.col("publisher")))
        
        # Select and rename columns for silver layer
        .select(
            F.col("appid"),
            F.col("name"),
            F.col("release_date").alias("release_date_original"),
            F.col("release_date_parsed").alias("release_date"),
            F.col("release_year"),
            F.col("is_free"),
            F.col("price_launch"),
            F.col("genres"),
            F.col("categories"),
            F.col("num_languages"),
            F.col("platforms_count"),
            F.col("developer_clean").alias("developer"),
            F.col("publisher_clean").alias("publisher"),
            F.col("owners_low_numeric").alias("owners_low"),
            F.col("owners_high"),
            F.col("owners_mid"),
            F.col("positive_reviews"),
            F.col("negative_reviews"),
            F.col("total_reviews"),
            F.col("review_score"),
            F.col("avg_playtime_forever"),
            F.col("is_aaa_bool").alias("is_aaa")
        )
    )
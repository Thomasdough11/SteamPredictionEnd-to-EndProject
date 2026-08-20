from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="bronze_steam_games",
    comment="Raw Steam games data ingested from source table"
)
def bronze_steam_games():
    """Read raw Steam games data as-is from the source table."""
    return spark.read.table("workspace.default.steamtable")
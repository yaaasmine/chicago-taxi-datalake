"""Raw (bronze) schema of the Chicago Taxi Trips CSV export.

Bronze is read with every column as a string: typing happens explicitly in the
silver step, so a malformed value becomes a NULL we can detect and reject
instead of failing the whole read.
"""

from pyspark.sql.types import StringType, StructField, StructType

RAW_COLUMNS = [
    "trip_id",
    "taxi_id",
    "trip_start_timestamp",
    "trip_end_timestamp",
    "trip_seconds",
    "trip_miles",
    "pickup_census_tract",
    "dropoff_census_tract",
    "pickup_community_area",
    "dropoff_community_area",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "payment_type",
    "company",
    "pickup_centroid_latitude",
    "pickup_centroid_longitude",
    "pickup_centroid_location",
    "dropoff_centroid_latitude",
    "dropoff_centroid_longitude",
    "dropoff_centroid_location",
]

RAW_SCHEMA = StructType([StructField(name, StringType(), nullable=True) for name in RAW_COLUMNS])

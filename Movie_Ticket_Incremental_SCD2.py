# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# Paths
INCREMENTAL_PATH = "/Volumes/movie_ticket_dbt/source/input_file/movie_ticket_incremental_data.csv"

# COMMAND ----------

# READ INITIAL
silver_df = spark.table(
    "movie_ticket_dbt.silver.movie_booking_silver"
)
display(silver_df)

# COMMAND ----------

# READ INCREMENTAL
incremental_df = spark.read.option("header",True).option("inferSchema",True).csv(INCREMENTAL_PATH)
display(incremental_df)

# COMMAND ----------

# INVALID RECORDS IN INCREMENTAL
invalid_incremental_df = incremental_df.filter(
     # Booking ID
    col("booking_id").isNull() |
    (trim(col("booking_id")) == "") |

    # Customer ID
    col("customer_id").isNull() |
    (trim(col("customer_id")) == "") |

    # Movie Name
    col("movie_name").isNull() |
    (trim(col("movie_name")) == "") |

    # Cinema Name
    col("cinema_name").isNull() |
    (trim(col("cinema_name")) == "") |

    # City
    col("city").isNull() |
    (trim(col("city")) == "") |

    # Screen Type
    col("screen_type").isNull() |
    (~
        when(
            trim(col("screen_type").cast("string")).isin("2", "2.0"),
            lit("2D")
        )
        .when(
            trim(col("screen_type").cast("string")).isin("3", "3.0"),
            lit("3D")
        )
        .otherwise(upper(trim(col("screen_type").cast("string"))))
        .isin("2D", "3D", "IMAX")
    ) |

    # Ticket Count
    col("ticket_count").isNull() |
    (col("ticket_count") <= 0) |

    # Ticket Price
    col("ticket_price").isNull() |
    (col("ticket_price") <= 0) |

    # Convenience Fee
    col("convenience_fee").isNull() |
    (col("convenience_fee") < 0) |

    # Booking Date
    col("booking_date").isNull() |

    # Booking Status
    col("booking_status").isNull() |
    (trim(col("booking_status")) == "") |
    (~upper(trim(col("booking_status"))).isin(
        "CONFIRMED",
        "COMPLETED",
        "CANCELLED"
    ))
)
    

display(invalid_incremental_df)

invalid_incremental_df.write.format('delta').mode('overwrite').saveAsTable(
    'movie_ticket.bronze.movie_ticket_invalid_records'
)

# COMMAND ----------

reject_df = invalid_incremental_df.withColumn(
    "reject_reason",
    when(
        col("booking_id").isNull() |
        (trim(col("booking_id")) == ""),
        "Missing Booking ID"
    )
    .when(
        col("customer_id").isNull() |
        (trim(col("customer_id")) == ""),
        "Missing Customer ID"
    )
    .when(
        col("movie_name").isNull(),
        "Missing Movie Name"
    )
    .when(
        col("cinema_name").isNull(),
        "Missing Cinema Name"
    )
    .when(
        col("city").isNull(),
        "Missing City"
    )
    .when(
        col("screen_type").isNull(),
        "Missing Screen Type"
    )
    .when(
        col("ticket_count") <= 0,
        "Invalid Ticket Count"
    )
    .when(
        col("ticket_price") <= 0,
        "Invalid Ticket Price"
    )
    .when(
        col("convenience_fee") < 0,
        "Invalid Convenience Fee"
    )
    .when(
        col("booking_date").isNull(),
        "Missing Booking Date"
    )
    .otherwise(
        "Invalid Booking Status"
    )
)


# COMMAND ----------

display(reject_df)

# COMMAND ----------

# VALID RECORDS IN INCREMENTAL
valid_incremental_df = incremental_df.exceptAll(invalid_incremental_df)

display(valid_incremental_df)

# COMMAND ----------

# CHECK DUPLICATES INSIDE INCREMENTAL FILE
incremental_duplicates = (
    valid_incremental_df
    .groupBy('booking_id')
    .count()
    .filter(col('count') > 1)
)

display(incremental_duplicates)

# COMMAND ----------

# REMOVE DUPLICATES IN INCREMENTAL
incremental_dedup_df = valid_incremental_df.dropDuplicates(['booking_id'])
display(incremental_dedup_df)

# COMMAND ----------

# COMBINE SILVER + INCREMENTAL
# Normalize incremental columns to the shared schema before union
incremental_norm_df = (incremental_dedup_df
    .withColumn('screen_type',
        when(trim(col('screen_type').cast('string')).isin('2', '2.0'), lit('2D'))
        .when(trim(col('screen_type').cast('string')).isin('3', '3.0'), lit('3D'))
        .otherwise(upper(trim(col('screen_type').cast('string')))))
    .withColumn('ticket_price', col('ticket_price').cast('double')))

# Align the silver table to the shared booking columns before union
silver_base_df = (silver_df
    .select(*incremental_norm_df.columns)
    .withColumn('booking_date', to_date(col('booking_date')))
    .withColumn('ticket_count', col('ticket_count').cast('int'))
    .withColumn('ticket_price', col('ticket_price').cast('double')))

combined_df = silver_base_df.unionByName(incremental_norm_df)
display(combined_df)

# COMMAND ----------

# INITIAL SCD2 LOAD
scd2_df = (
    combined_df
    .withColumn('effective_date', current_date())
    .withColumn('is_current', lit('ACTIVE'))
    .withColumn('end_date', when(col('is_current') == 'ACTIVE', lit(None).cast('date')).otherwise(lit('9999-12-31').cast('date')))
)

display(scd2_df)

scd2_df.write.format('delta')\
    .mode('overwrite')\
        .option('overwriteSchema','True')\
    .saveAsTable('movie_ticket_dbt.silver.movie_ticket_scd2')

# COMMAND ----------

display(spark.table('movie_ticket_dbt.silver.movie_ticket_scd2'))

# COMMAND ----------

# SCD2 CHANGE CHECK
silver_src = spark.table('movie_ticket_dbt.silver.movie_booking_silver')
scd_target = spark.table('movie_ticket_dbt.silver.movie_ticket_scd2')

changed_records = (
    silver_src.alias('s')
    .join(scd_target.alias('t'),'booking_id')
    .filter(col('s.booking_status') != col('t.booking_status'))
    .select('s.*')
)

display(changed_records)
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, round, desc
import os

spark = SparkSession.builder \
    .appName("GoIT_HW_03") \
    .getOrCreate()

current_dir = os.getcwd()
def get_path(filename):
    return "file:///" + os.path.join(current_dir, filename).replace('\\', '/')


# ПУНКТ 1, 2: 
print("--- Loading Data ---")
users_df = spark.read.csv(get_path("users.csv"), header=True, inferSchema=True).dropna()
purchases_df = spark.read.csv(get_path("purchases.csv"), header=True, inferSchema=True).dropna()
products_df = spark.read.csv(get_path("products.csv"), header=True, inferSchema=True).dropna()

# ПУНКТ 3: Загальна сума покупок за кожною категорією

df_joined = purchases_df.join(products_df, "product_id", "inner") \
    .withColumn("total_amount", col("quantity") * col("price"))

category_totals = df_joined.groupby("category") \
    .agg(sum("total_amount").alias("total_sales")) \
    .orderBy("category")

print("\n=== ПУНКТ 3: Сума покупок за категоріями ===")
category_totals.show()


# ПУНКТ 4: Сума покупок за категоріями (вік 18-25)

df_full = df_joined.join(users_df, "user_id", "inner")

df_18_25 = df_full.filter((col("age") >= 18) & (col("age") <= 25))

category_totals_18_25 = df_18_25.groupby("category") \
    .agg(sum("total_amount").alias("sales_18_25")) \
    .orderBy("category")

print("\n=== ПУНКТ 4: Сума покупок (вік 18-25) ===")
category_totals_18_25.show()

# ПУНКТ 5: Частка покупок (%) для віку 18-25
total_spending = category_totals_18_25.agg(sum("sales_18_25")).collect()[0][0]

result_df = category_totals_18_25.withColumn(
    "percentage", 
    round((col("sales_18_25") / total_spending) * 100, 2)
)

print("\n=== ПУНКТ 5: Частка покупок (%) ===")
result_df.show()

# ПУНКТ 6: Топ 3 категорії

top_3_categories = result_df.orderBy(desc("percentage")).limit(3)

print("\n=== ПУНКТ 6: Топ 3 категорії ===")
top_3_categories.show()

spark.stop()
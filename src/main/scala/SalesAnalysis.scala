import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
object SalesAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Retail Sales Analysis").master("local[2]")
      .config("spark.sql.shuffle.partitions", "4").getOrCreate()
    import spark.implicits._

    try {
      val sc = spark.sparkContext
      sc.setLogLevel("ERROR")
      val raw = spark.read.option("header", "true").csv("data/retail_sales_dataset.csv")
      val orders = raw.select(
        trim($"order_id").as("transaction_id"),
        trim($"product_name").as("product_name"),
        trim($"product_category").as("category"),
        trim($"city").as("store_location"),
        expr("try_cast(quantity as decimal(16,4))").as("quantity"),
        expr("try_cast(unit_price as decimal(12,2))").as("unit_price"),
        coalesce(expr("try_cast(order_date as date)"),
          to_date(try_to_timestamp($"order_date", lit("dd/MM/yyyy"))),
          to_date(try_to_timestamp($"order_date", lit("MMMM dd, yyyy")))).as("transaction_date")
      ).withColumn("id_count", count(lit(1)).over(Window.partitionBy($"transaction_id")))

      println("Transaction schema and sample")
      orders.drop("id_count").printSchema()
      orders.drop("id_count").show(5, false)
      val rowCount = orders.count().toInt
      val textFields = Seq("transaction_id", "product_name", "category", "store_location")
      val hasText = textFields.map(name => length(col(name)) > 0).reduce(_ && _)
      val valid = coalesce(hasText && ($"quantity" > 0) && ($"quantity" === floor($"quantity")) &&
        ($"unit_price" > 0) && $"transaction_date".isNotNull && ($"id_count" === 1), lit(false))
      val invalid = orders.filter(!valid)
      val invalidCount = invalid.count().toInt
      println(s"Missing or invalid records: $invalidCount of $rowCount")
      invalid.orderBy($"transaction_id").show(invalidCount, false)

      val sales = orders.filter(valid).drop("id_count")
        .withColumn("total_sales", $"quantity" * $"unit_price")
      println("Total sales per transaction (INR)")
      sales.select($"transaction_id", $"total_sales").orderBy($"transaction_id").show(rowCount, false)

      sc.setJobGroup("category", "Revenue by category")
      val categoryRevenue = sales.groupBy($"category").agg(sum($"total_sales").as("revenue"))
        .orderBy(desc("revenue"))
      println("Category revenue execution plan")
      categoryRevenue.explain(true)
      println(s"Category jobs before show: ${sc.statusTracker.getJobIdsForGroup("category").length}")
      println("Revenue by category (INR)")
      categoryRevenue.show(false)
      println(s"Category jobs after show: ${sc.statusTracker.getJobIdsForGroup("category").length}")
      sc.clearJobGroup()

      println("Top five products by units sold")
      sales.groupBy($"product_name").agg(sum($"quantity").as("units_sold"))
        .orderBy(desc("units_sold"), asc("product_name")).show(5, false)
      println("Revenue by store location (INR)")
      sales.groupBy($"store_location").agg(sum($"total_sales").as("revenue"))
        .orderBy(desc("revenue")).show(rowCount, false)
      println("Transactions above INR 10,000")
      sales.filter($"total_sales" > 10000).orderBy(desc("total_sales"), asc("transaction_id"))
        .show(rowCount, false)

      println("Revenue by category using an RDD (INR)")
      val rddRevenue = sales.select($"category", $"total_sales").rdd
        .map(row => row.getString(0) -> BigDecimal(row.getDecimal(1))).reduceByKey(_ + _)
      println(rddRevenue.toDebugString)
      rddRevenue.collect().sortBy(_._1).foreach(println)

      if (args.contains("--ui")) {
        println(s"Spark UI: ${sc.uiWebUrl.getOrElse("")}. Press Enter to exit.")
        scala.io.StdIn.readLine()
      }
    } finally spark.stop()
  }
}

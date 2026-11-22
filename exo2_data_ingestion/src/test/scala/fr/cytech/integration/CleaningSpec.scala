package fr.cytech.integration

import java.sql.Timestamp

import org.apache.spark.sql.SparkSession
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CleaningSpec extends AnyFlatSpec with Matchers {

  private val spark = SparkSession.builder()
    .master("local[1]").appName("test").getOrCreate()
  import spark.implicits._

  private val cols = Seq(
    "tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance",
    "passenger_count", "fare_amount", "total_amount", "VendorID",
    "RatecodeID", "payment_type", "PULocationID", "DOLocationID"
  )

  private val t1 = Timestamp.valueOf("2025-01-10 10:00:00")
  private val t2 = Timestamp.valueOf("2025-01-10 10:20:00")

  "validate" should "garder une course valide et rejeter les autres" in {
    val df = Seq(
      (t1, t2, 3.5, 1.0, 12.0, 15.0, 1, 1.0, 1L, 100, 200), // valide
      (t1, t2, -1.0, 1.0, 12.0, 15.0, 1, 1.0, 1L, 100, 200), // distance négative
      (t2, t1, 3.5, 1.0, 12.0, 15.0, 1, 1.0, 1L, 100, 200)  // dropoff avant pickup
    ).toDF(cols: _*)

    val result = Cleaning.validate(df, 2025, 1)
    result.count() shouldBe 1
  }
}
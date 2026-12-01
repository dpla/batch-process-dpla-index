package dpla.batch_process_dpla_index.processes

import java.nio.file.Files

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** dpla/ingestion3#831 retires the `object` field. ParquetDump reads every
  * hub's latest enrichment Avro in one load, so for a while some files have
  * `object` and some don't. This checks that such a mix can be read (in either
  * order, since Spark takes the schema from one file) and that dropping
  * `object` leaves every row with its other fields intact.
  */
class MixedObjectAvroTest extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName("MixedObjectAvroTest")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private def writeAvro(withObject: Boolean): String = {
    import spark.implicits._
    val dir = Files.createTempDirectory("avro").resolve("data").toString
    val base = Seq(
      (if (withObject) "old" else "new", "https://example.org/thumb.jpg")
    ).toDF("id", "previewUri")
      .withColumn("preview", struct(col("previewUri").as("uri")))
      .drop("previewUri")
    val df =
      if (withObject) base.withColumn("object", struct(lit("https://example.org/full.jpg").as("uri")))
      else base
    df.write.format("avro").save(dir)
    dir
  }

  private lazy val oldPath = writeAvro(withObject = true)
  private lazy val newPath = writeAvro(withObject = false)

  private def readBothAndDrop(paths: String*): Seq[(String, String)] =
    spark.read.format("avro").load(paths: _*)
      .drop("object")
      .select(col("id"), col("preview.uri"))
      .collect()
      .map(r => (r.getString(0), r.getString(1)))
      .toSeq
      .sortBy(_._1)

  private val expected = Seq(
    ("new", "https://example.org/thumb.jpg"),
    ("old", "https://example.org/thumb.jpg")
  )

  "Reading old and new enrichment Avro together" should "work when an old file (with object) is listed first" in {
    readBothAndDrop(oldPath, newPath) shouldBe expected
  }

  it should "work when a new file (without object) is listed first" in {
    readBothAndDrop(newPath, oldPath) shouldBe expected
  }

  it should "leave no object column after drop" in {
    spark.read.format("avro").load(oldPath, newPath).drop("object").columns should not contain "object"
  }
}

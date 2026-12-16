package dpla.batch_process_dpla_index.processes

import java.nio.file.Files

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The export keeps only the records each hub's published JSONL has, so a
  * record taken down from the JSONL isn't exported (dpla/ingestion3#866).
  */
class KeepPublishedTest extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName("KeepPublishedTest")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  /** Writes ids as an enrichment run of `hub` laid out as in S3, and returns its path. */
  private def run(root: String, hub: String, ids: String*): String = {
    import spark.implicits._
    val path = s"$root/$hub/enrichment/20251229_000000-$hub-MAP4_0.EnrichRecord.avro"
    ids.toDF("id").write.format("avro").save(path)
    path
  }

  private def kept(root: String, published: (String, String)*): Seq[(String, String)] = {
    import spark.implicits._
    val records = ParquetDump.withHub(spark.read.format("avro").load(
      run(root, "orbis-cascade", "a", "b", "c"),
      run(root, "texas", "x", "y")
    ))
    ParquetDump.keepPublished(records, published.toDF("_hub", "id"))
      .collect().map(r => (r.getAs[String]("_hub"), r.getAs[String]("id"))).toSeq.sorted
  }

  private def root = Files.createTempDirectory("dpla-master-dataset").toString

  "keepPublished" should "drop the records that aren't in their hub's JSONL" in {
    kept(root, "orbis-cascade" -> "a", "orbis-cascade" -> "c", "texas" -> "x", "texas" -> "y") shouldBe
      Seq("orbis-cascade" -> "a", "orbis-cascade" -> "c", "texas" -> "x", "texas" -> "y")
  }

  it should "match ids within the hub only" in {
    kept(root, "orbis-cascade" -> "b", "texas" -> "a", "texas" -> "x") shouldBe
      Seq("orbis-cascade" -> "b", "texas" -> "x")
  }

  it should "keep everything the JSONL has, and add nothing the enrichment lacks" in {
    kept(root, "orbis-cascade" -> "a", "orbis-cascade" -> "b", "orbis-cascade" -> "c", "orbis-cascade" -> "new",
      "texas" -> "x", "texas" -> "y") should have size 5
  }
}

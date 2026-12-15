package dpla.batch_process_dpla_index.processes

import java.nio.file.Files

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** A hub on a stand-in enrichment run keeps only the records its published
  * JSONL has (dpla/ingestion3#866); other hubs keep all of theirs.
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

  private def kept(root: String, checked: Set[String], published: (String, String)*): Seq[(String, String)] = {
    import spark.implicits._
    val records = ParquetDump.withHub(spark.read.format("avro").load(
      run(root, "orbis-cascade", "a", "b", "c"),
      run(root, "texas", "x", "y")
    ))
    val ids = published.toDF("_hub", "id")
    ParquetDump.keepPublished(records, checked, ids)
      .collect().map(r => (r.getAs[String]("_hub"), r.getAs[String]("id"))).toSeq.sorted
  }

  private def root = Files.createTempDirectory("dpla-master-dataset").toString

  "keepPublished" should "drop a checked hub's records that aren't in its JSONL, and keep other hubs whole" in {
    kept(root, Set("orbis-cascade"), "orbis-cascade" -> "a", "orbis-cascade" -> "c", "texas" -> "x") shouldBe
      Seq("orbis-cascade" -> "a", "orbis-cascade" -> "c", "texas" -> "x", "texas" -> "y")
  }

  it should "match ids within the hub only" in {
    kept(root, Set("orbis-cascade"), "texas" -> "a") shouldBe Seq("texas" -> "x", "texas" -> "y")
  }

  it should "keep everything when no hub is checked" in {
    kept(root, Set.empty) should have size 5
  }
}

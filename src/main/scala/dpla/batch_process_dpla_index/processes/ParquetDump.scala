package dpla.batch_process_dpla_index.processes

import dpla.batch_process_dpla_index.helpers.{EnrichmentRuns, LocalFileWriter, ManifestWriter, PathHelper, S3FileHelper}
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._

object ParquetDump extends LocalFileWriter with S3FileHelper with ManifestWriter {

  private def modifyColumns(df: DataFrame): DataFrame =
    df
      .withColumn("uri", col("dplaUri.value"))
      .withColumn("id", substring_index(col("dplaUri.value"), "http://dp.la/api/items/", -1))
      .drop("dplaUri")
      .drop("originalRecord")
      .withColumn("hasView", transform(col("hasView"), edmWebResource))
      .withColumn("rights", col("edmRights.value"))
      .drop("edmRights")
      .drop("sidecar")
      .drop("messages")
      // object was retired from the ingestion3 model (dpla/ingestion3#831).
      // Older enrichment files still have it; drop is a no-op where it's absent.
      .drop("object")
      .withColumn("preview", edmWebResource(col("preview")))
      .withColumn("iiifManifest", col("iiifManifest").getItem("value"))
      .withColumn("isShownAt", edmWebResource(col("isShownAt")))
      .withColumn("mediaMaster", transform(col("mediaMaster"), edmWebResource))
      .withColumn("provider", edmAgent(col("provider")))
      .withColumn("dataProvider", edmAgent(col("dataProvider")))
      .withColumn("intermediateProvider", edmAgent(col("intermediateProvider")))
      .drop("tags")
      .withColumn("sourceResource", struct(
        col("sourceResource.alternateTitle"),
        transform(col("sourceResource.collection"), dcmiTypeCollection).alias("collection"),
        transform(col("sourceResource.contributor"), edmAgent).alias("contributor"),
        transform(col("sourceResource.creator"), edmAgent).alias("creator"),
        col("sourceResource.date"),
        col("sourceResource.description"),
        col("sourceResource.extent"),
        col("sourceResource.format"),
        col("sourceResource.identifier"),
        transform(col("sourceResource.language"), skosConcept).alias("language"),
        transform(col("sourceResource.place"), dplaPlace).alias("place"),
        transform(col("sourceResource.publisher"), edmAgent).alias("publisher"),
        transform(col("sourceResource.relation"), element => element.getItem("value")).alias("relation"),
        col("sourceResource.replacedBy"),
        col("sourceResource.replaces"),
        col("sourceResource.rights"),
        transform(col("sourceResource.rightsHolder"), edmAgent).alias("rightsHolder"),
        transform(col("sourceResource.subject"), skosConcept).alias("subject"),
        col("sourceResource.temporal"),
        col("sourceResource.title"),
        col("sourceResource.type")
      ))

  private val passthrough: (Column, String) => Column = (col, name) =>
    col.getItem(name).alias(name)

  private val deValue: (Column, String) => Column = (col, name) =>
    col.getItem(name).getItem("value").alias(name)

  private val dplaPlace: Column => Column = col =>
    struct(
      passthrough(col, "name"),
      passthrough(col, "city"),
      passthrough(col, "county"),
      passthrough(col, "state"),
      passthrough(col, "country"),
      passthrough(col, "region"),
      passthrough(col, "coordinates"),
      deValue(col, "exactMatch")
    )

  private val dcmiTypeCollection: Column => Column = col =>
    struct(
      passthrough(col, "title"),
      passthrough(col, "description"),
      edmWebResource(col.getItem("isShownAt")).alias("isShownAt")
    )

  private val skosConcept: Column => Column = col =>
    struct(
      passthrough(col, "concept"),
      passthrough(col, "providedLabel"),
      passthrough(col, "note"),
      deValue(col, "scheme"),
      transform(col.getItem("exactMatch"), element => element.getItem("value")).alias("exactMatch"),
      transform(col.getItem("closeMatch"), element => element.getItem("value")).alias("closeMatch")
    )

  private val edmAgent: Column => Column = col =>
    struct(
      deValue(col, "uri"),
      passthrough(col, "name"),
      passthrough(col, "providedLabel"),
      passthrough(col, "note"),
      deValue(col, "scheme"),
      transform(
        col.getItem("exactMatch"),
        element => element.getItem("value")
      ).alias("exactMatch"),
      transform(
        col.getItem("closeMatch"),
        element => element.getItem("value")
      ).alias("closeMatch")
    )

  private val edmWebResource: Column => Column = col =>
    struct(
      col.getItem("uri").getItem("value").alias("uri"),
      col.getItem("fileFormat").alias("format"),
      col.getItem("dcRights").alias("rights"),
      col.getItem("edmRights").alias("edmRights"),
      col.getItem("isReferencedBy").getItem("value").alias("isReferencedBy")
    )

  /** The hub folder each record was read from; the runs are all read in one
    * load, since Spark takes the Avro schema from one file and can't union runs
    * read with different ones.
    */
  private val HubCol = "_hub"

  private[processes] def withHub(df: DataFrame): DataFrame =
    df.withColumn(HubCol, regexp_extract(input_file_name(), "([^/]+)/enrichment/", 1))

  /** The record ids in a hub's published JSONL. Each line is an index document,
    * `{"_id": ..., "_source": {"id": ...}}`, in every JSONL in use (2020 on).
    */
  private def publishedIds(spark: SparkSession, hub: String, jsonlPath: String): DataFrame =
    spark.read.text(jsonlPath)
      .select(lit(hub).as(HubCol), get_json_object(col("value"), "$._source.id").as("id"))

  /** Drops the records whose id isn't in their hub's published JSONL.
    * Takedowns remove records from the JSONL and leave the enrichment as it
    * was, so any hub's run can have records that aren't public.
    *
    * @param published (hub, id) of every record in the published JSONL
    */
  private[processes] def keepPublished(records: DataFrame, published: DataFrame): DataFrame = {
    // Finding the few ids to drop first, and broadcasting them, saves shuffling
    // every full record.
    val unpublished = records.select(HubCol, "id").join(published, Seq(HubCol, "id"), "left_anti")
    records.join(functions.broadcast(unpublished), Seq(HubCol, "id"), "left_anti")
  }

  private def dump(spark: SparkSession, inPaths: Seq[String], outPath: String, jsonl: Map[String, String]): Unit = {
    val records = modifyColumns(withHub(spark.read.format("avro").load(inPaths: _*)))
    val published = jsonl.map { case (hub, path) => publishedIds(spark, hub, path) }.reduce(_ union _)
    val kept = keepPublished(records, published)
    // The join puts its key columns first; keep the export's column order.
    val columns = records.columns.filterNot(_ == HubCol).map(col)
    kept.select(columns: _*).write.parquet(outPath)
  }

  def execute(spark: SparkSession, inBucket: String, outBucket: String, excludedHubs: Set[String] = Set.empty): String = {
    if (excludedHubs.nonEmpty)
      println(s"Excluding hubs from parquet dump: ${excludedHubs.toSeq.sorted.mkString(", ")}")
    // Not simply the newest enrichment: the one each hub's published JSONL, and
    // so the search index, was made from.
    val jsonl = EnrichmentRuns.publishedJsonl(inBucket, excludedHubs)
    val choices = EnrichmentRuns.chooseFrom(inBucket, jsonl, excludedHubs)
    EnrichmentRuns.printNotes(choices)
    val paths = EnrichmentRuns.paths(inBucket, choices)
    // Fail the step, which cancels the ones after it: MqReports and Sitemap read
    // this month's export, and would find none, or one left by an earlier run.
    if (paths.isEmpty)
      throw new RuntimeException(s"No hub in $inBucket has a usable enrichment run; no Parquet export was written.")
    val outPath = PathHelper.parquetPath(outBucket)
    dump(spark, paths, outPath, jsonl.map { case (hubFolder, path) => hubFolder.stripSuffix("/") -> path })
    // Which run each hub came from, and any warnings. Written after the data,
    // because Spark won't write into a folder that already exists; its readers
    // ignore names that start with an underscore.
    val manifest = buildManifest(EnrichmentRuns.notes(choices))
    if (outPath.startsWith("s3")) writeS3(outPath, "_MANIFEST", manifest)
    else writeLocal(outPath, "_MANIFEST", manifest)
    outPath
  }

  private val jobname = "Batch process DPLA index: Parquet Dump"
  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName(jobname)
    val spark = SparkSession.builder().config(conf).getOrCreate()
    val inBucket = args(0)
    val outBucket = args(1)
    val excludedHubs = if (args.length > 2 && args(2).nonEmpty) args(2).split(",").map(_.trim).toSet else Set.empty[String]
    val result = execute(spark, inBucket, outBucket, excludedHubs)
    println("Parquet saved to " + result)
    spark.stop()
  }
}

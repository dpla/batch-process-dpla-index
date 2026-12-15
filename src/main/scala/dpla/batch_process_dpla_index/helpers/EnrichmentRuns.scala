package dpla.batch_process_dpla_index.helpers

import com.amazonaws.services.s3.model.AmazonS3Exception

/** Picks the enrichment run the Parquet export reads for each hub.
  *
  * The search index is built from each hub's newest JSONL in S3, so the export
  * (and the sitemaps and MQ reports made from it) has to use the enrichment run
  * that JSONL was made from. The newest enrichment may be another run: one can
  * be in S3 whose JSONL was held back, and some were never uploaded
  * (dpla/ingestion3#866).
  */
object EnrichmentRuns extends S3FileHelper {

  sealed trait Choice { def note: String }

  /** The run the published JSONL was made from. */
  case class Matched(run: String) extends Choice {
    val note = s"$run (made the published JSONL)"
  }

  /** The repaired copy of a legacy run. See [[RepairedRun]]. */
  case class Repaired(run: String) extends Choice {
    val note = s"$run (schema-repaired copy; $OnlyPublished)"
  }

  /** The matching run isn't in S3; this older one stands in for it. */
  case class Fallback(run: String, why: String) extends Choice {
    val note = s"WARNING: $run does not match the published JSONL: $why; $OnlyPublished"
  }

  private val OnlyPublished = "only records in the published JSONL are exported"

  /** Whether the run stands in for the one that made the published JSONL.
    * Records can have been removed from a JSONL after it was made (mt,
    * orbis-cascade and cdl have far fewer records in theirs than in their
    * enrichment), so the export keeps only the ids that JSONL has.
    */
  def isStandIn(choice: Choice): Boolean = choice match {
    case _: Repaired | _: Fallback => true
    case _                         => false
  }

  /** Nothing usable: the hub is left out of the export. */
  case class Skipped(why: String) extends Choice {
    val note = s"WARNING: left out of the export: $why"
  }

  /** Copies SchemaRepair wrote in December 2025 of runs whose Avro schema
    * ParquetDump can't read beside today's. The originals are still in S3 and
    * are what the old JSONL manifests name, so the copy has to win over them.
    */
  private val RepairedRun = """^202512(29|31)_00000\d-.*""".r.pattern

  private def isRepaired(run: String): Boolean = RepairedRun.matcher(run).matches

  /** The YYYYMMDD_HHMMSS a run name starts with; comparable as text. */
  private def stamp(run: String): String = run.take(15)

  /** The run name on the `Input:` line of a JSONL manifest. The path before it
    * is wherever the ingest ran, so only the last part means anything here.
    */
  def sourceRun(manifest: String): Option[String] =
    manifest.linesIterator
      .map(_.trim)
      .collectFirst { case line if line.startsWith("Input:") => line.stripPrefix("Input:").trim }
      .map(_.stripSuffix("/").split("/").last)
      .filter(_.nonEmpty)

  /** @param jsonlRun    the hub's published JSONL run, if it has one
    * @param source      the enrichment run that JSONL's manifest names
    * @param enrichments every enrichment run the hub has in S3
    * @param isComplete  whether a run has its _SUCCESS
    */
  def choose(
      jsonlRun: Option[String],
      source: Option[String],
      enrichments: Seq[String],
      isComplete: String => Boolean
  ): Choice = jsonlRun match {
    case None => Skipped("it has no published JSONL, so it isn't in the index")
    case Some(jsonl) =>
      val newestFirst = enrichments.sorted.reverse
      val repaired = newestFirst
        .filter(run => isRepaired(run) && stamp(source.getOrElse(jsonl)) < stamp(run))
        .find(isComplete)
      lazy val matched = source.filter(run => enrichments.contains(run) && isComplete(run))
      // Never newer than the run it stands in for: that would put records in
      // the export that aren't in the index. The JSONL's own date is only a
      // limit when the source isn't known, since a JSONL can be rebuilt from an
      // enrichment weeks older than itself.
      lazy val older = newestFirst.filter(stamp(_) <= stamp(source.getOrElse(jsonl))).find(isComplete)
      val why = source match {
        case Some(run) => s"it was made from $run, which isn't complete in S3"
        case None      => s"the manifest of $jsonl doesn't name its enrichment run"
      }
      repaired.map(Repaired)
        .orElse(matched.map(Matched))
        .orElse(older.map(Fallback(_, why)))
        .getOrElse(Skipped(s"$why, and there is no older run to use"))
  }

  /** Each hub's published JSONL, by hub folder ("hub/"). The same lookup
    * JsonlDump uses, so the two exports agree on the JSONL.
    */
  def publishedJsonl(bucket: String, excludedHubs: Set[String] = Set.empty): Map[String, String] =
    getLatestMasterDatasetPathsForType(bucket, "jsonl", excludedHubs)

  /** The chosen run for every hub that has any enrichment or JSONL. */
  def chooseAll(bucket: String, excludedHubs: Set[String] = Set.empty): Map[String, Choice] =
    chooseFrom(bucket, publishedJsonl(bucket, excludedHubs), excludedHubs)

  /** As chooseAll, from a publishedJsonl the caller has already read. */
  def chooseFrom(bucket: String, jsonl: Map[String, String], excludedHubs: Set[String]): Map[String, Choice] = {
    val hubs = jsonl.keySet ++ getLatestMasterDatasetPathsForType(bucket, "enrichment", excludedHubs).keySet
    hubs.map { hubFolder =>
      val source = jsonl.get(hubFolder).flatMap(path => readObject(bucket, getKey(path) + "/_MANIFEST")).flatMap(sourceRun)
      hubFolder -> choose(
        jsonl.get(hubFolder).map(_.stripSuffix("/").split("/").last),
        source,
        listFolders(bucket, hubFolder + "enrichment/"),
        run => s3client.doesObjectExist(bucket, s"${hubFolder}enrichment/$run/_SUCCESS")
      )
    }.toMap
  }

  /** What was chosen, by hub name, for a log or a manifest. */
  def notes(choices: Map[String, Choice]): Map[String, String] =
    choices.map { case (hubFolder, choice) => hubFolder.stripSuffix("/") -> choice.note }

  /** Paths of the chosen runs; a skipped hub has none. */
  def paths(bucket: String, choices: Map[String, Choice]): Seq[String] =
    choices.toSeq.sortBy(_._1).flatMap { case (hubFolder, choice) =>
      val run = choice match {
        case Matched(r)     => Some(r)
        case Repaired(r)    => Some(r)
        case Fallback(r, _) => Some(r)
        case Skipped(_)     => None
      }
      run.map(r => s"s3a://$bucket/${hubFolder}enrichment/$r/")
    }

  def printNotes(choices: Map[String, Choice]): Unit =
    notes(choices).toSeq.sorted.foreach { case (hub, note) => println(s"$hub: $note") }

  /** The object's text, or None if it isn't there. Any other error is thrown:
    * a failed read must not pass for a manifest that doesn't exist.
    */
  private def readObject(bucket: String, key: String): Option[String] =
    try Some(s3client.getObjectAsString(bucket, key))
    catch { case e: AmazonS3Exception if e.getStatusCode == 404 => None }

  /** Prints what the next export would read, without running it.
    * Args: bucket, and optionally a comma-separated list of hubs to exclude.
    */
  def main(args: Array[String]): Unit =
    printNotes(chooseAll(args(0), args.lift(1).toSeq.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty).toSet))
}

package dpla.batch_process_dpla_index.helpers

import dpla.batch_process_dpla_index.helpers.EnrichmentRuns._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class EnrichmentRunsTest extends AnyFlatSpec with Matchers {

  private def enriched(stamp: String) = s"$stamp-hub-MAP4_0.EnrichRecord.avro"
  private def jsonl(stamp: String) = Some(s"$stamp-hub-MAP3_1.IndexRecord.jsonl")
  private val allComplete: String => Boolean = _ => true

  "sourceRun" should "read the run name from a manifest, wherever the ingest ran" in {
    sourceRun(
      """Provider: digitalnc
        |Activity: JSON-L
        |Input: /home/ec2-user/data//digitalnc/enrichment/20260729_133442-digitalnc-MAP4_0.EnrichRecord.avro
        |Record count: 757343""".stripMargin
    ) shouldBe Some("20260729_133442-digitalnc-MAP4_0.EnrichRecord.avro")
    sourceRun(s"Input: /data/hub/enrichment/${enriched("20260101_000000")}/") shouldBe Some(enriched("20260101_000000"))
  }

  it should "be None when the manifest names no input" in {
    sourceRun("Provider: hub\nRecord count: 1") shouldBe None
    sourceRun("Input:") shouldBe None
  }

  "choose" should "use the run that made the JSONL, not a newer one whose JSONL was held back" in {
    val source = enriched("20260801_010000")
    choose(jsonl("20260819_010000"), Some(source), Seq(source, enriched("20261125_010000")), allComplete) shouldBe
      Matched(source)
  }

  it should "use the repaired copy over the legacy run the manifest names" in {
    val legacy = enriched("20211012_144026")
    val repaired = enriched("20251229_000000")
    choose(jsonl("20211012_144514"), Some(legacy), Seq(legacy, repaired), allComplete) shouldBe Repaired(repaired)
  }

  it should "use the repaired copy when an old JSONL has no manifest" in {
    val repaired = enriched("20251229_000000")
    choose(jsonl("20240404_000000"), None, Seq(enriched("20230320_144806"), repaired), allComplete) shouldBe
      Repaired(repaired)
  }

  it should "use the last repaired copy where there are several" in {
    val runs = Seq("20251231_000000", "20251231_000001", "20251231_000002").map(enriched)
    choose(jsonl("20200219_135440"), None, runs, allComplete) shouldBe Repaired(runs.last)
  }

  it should "not use a repaired copy once the hub has been ingested since" in {
    val source = enriched("20261124_231313")
    choose(jsonl("20261124_231349"), Some(source), Seq(enriched("20251229_000000"), source), allComplete) shouldBe
      Matched(source)
  }

  it should "fall back to an older run, never a newer one, when the matching run is missing" in {
    val older = enriched("20250830_202709")
    val choice = choose(
      jsonl("20260825_161323"),
      Some(enriched("20260825_160903")),
      Seq(older, enriched("20261210_010000")),
      allComplete
    )
    choice shouldBe a[Fallback]
    choice.asInstanceOf[Fallback].run shouldBe older
  }

  it should "not fall back to a run newer than the source, even if it is older than the JSONL" in {
    // A JSONL rebuilt in August from a July run, with a run between them whose
    // own JSONL was held back.
    val older = enriched("20251229_000000")
    val heldBack = enriched("20260801_010000")
    val source = Some(enriched("20260707_160845"))
    choose(jsonl("20260819_020203"), source, Seq(older, heldBack), allComplete) match {
      case Fallback(run, _) => run shouldBe older
      case other            => fail(s"expected a fallback, got $other")
    }
    choose(jsonl("20260819_020203"), source, Seq(heldBack), allComplete) shouldBe a[Skipped]
  }

  it should "not use a run without _SUCCESS" in {
    val source = enriched("20260825_160903")
    val older = enriched("20250830_202709")
    choose(jsonl("20260825_161323"), Some(source), Seq(older, source), _ != source) match {
      case Fallback(run, _) => run shouldBe older
      case other            => fail(s"expected a fallback, got $other")
    }
  }

  it should "leave a hub out when there is no JSONL, or only newer runs" in {
    choose(None, None, Seq(enriched("20260801_010000")), allComplete) shouldBe a[Skipped]
    choose(jsonl("20260819_010000"), None, Seq(enriched("20261125_010000")), allComplete) shouldBe a[Skipped]
    choose(jsonl("20260819_010000"), None, Seq.empty, allComplete) shouldBe a[Skipped]
  }

  "paths and notes" should "list the chosen runs, and report a skipped hub without giving it a path" in {
    val run = enriched("20260801_010000")
    val choices = Map[String, Choice]("b/" -> Skipped("no runs"), "a/" -> Matched(run))
    paths("bucket", choices) shouldBe Seq(s"s3a://bucket/a/enrichment/$run/")
    notes(choices).keySet shouldBe Set("a", "b")
    notes(choices)("b") should include("WARNING")
  }
}

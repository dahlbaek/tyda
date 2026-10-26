package com.choreograph.tyda.table

import java.nio.file.Files
import java.util.Comparator

import scala.util.Using

import org.scalatest.funsuite.AnyFunSuite

import com.choreograph.tyda.Codec
import com.choreograph.tyda.Dataset
import com.choreograph.tyda.FileMetadata
import com.choreograph.tyda.Format
import com.choreograph.tyda.iterator.IteratorRunner

object IfPresentSpec {
  final case class Model(f: String)
  final case class Date(date: Int)
  final case class DateAndOther(date: Int, other: String)

  object Unpartitioned extends PathTable[Model, Partitioner.None] {
    def prefix = "unpartitioned"
  }
  object ByDate extends PathTable[Model, Partitioner.Hive[Date]] {
    def prefix = "by-date"
  }
  object ByDateAndOther extends PathTable[Model, Partitioner.Hive[DateAndOther]] {
    def prefix = "by-date-and-other"
  }
  object ExternalUnpartitioned extends ReadablePathTable[Model, Partitioner.None] {
    def prefix = "external-unpartitioned"
    override def completion = Completion.AnyDataFile
  }
  object ExternalByDate extends ReadablePathTable[Model, Partitioner.Hive[Date]] {
    def prefix = "external-by-date"
    override def completion = Completion.AnyDataFile
  }

  final case class ArgsWithSource(source: Unpartitioned.Source, optional: Option[ByDate.Source])
  final case class ArgsWithIfPresent(
      source: IfPresent[Unpartitioned.Source],
      optional: Option[IfPresent[ByDate.Source]]
  )
  final case class ArgsWithLatest(source: Latest[ByDate.Source, Int])
  final case class ArgsWithIfPresentLatest(source: IfPresent[Latest[ByDate.Source, Int]])

  private final case class TempDir(path: java.nio.file.Path)
  private given Using.Releasable[TempDir] =
    dir => Using.resource(Files.walk(dir.path))(_.sorted(Comparator.reverseOrder()).forEach(Files.delete))

  def withTempDir[T](f: String => T): T =
    Using.resource(TempDir(Files.createTempDirectory("if-present-spec")))(dir => f(dir.path.toString))

  def write[M: Codec](path: String, values: Seq[M]): Unit =
    IteratorRunner.execute(Dataset.from(values).writeToPath(path, Format.Parquet))

  /** Writes `values` like a write that failed before completing. */
  def writeIncomplete[M: Codec](path: String, values: Seq[M]): Unit = {
    write(path, values)
    Files.delete(java.nio.file.Path.of(path, Dataset.SuccessMarker))
  }

  extension [T](ds: Dataset[T]) { def compute: Seq[T] = IteratorRunner.collect(ds) }

  given Presence.Check = Presence.Check(IteratorRunner)
}

class IfPresentSpec extends AnyFunSuite {
  import IfPresentSpec.{*, given}

  test("unpartitioned path that does not exist is absent") {
    withTempDir { dir => assert(IfPresent(Unpartitioned.source(s"$dir/missing")).readIfPresent.isEmpty) }
  }

  test("unpartitioned path that is an empty directory is absent") {
    withTempDir { dir =>
      Files.createDirectories(java.nio.file.Path.of(dir, Unpartitioned.prefix))
      assert(IfPresent(Unpartitioned.source(dir)).readIfPresent.isEmpty)
    }
  }

  // The iterator runner can not read unpartitioned paths, as that requires file metadata.
  test("unpartitioned path with data is present") {
    withTempDir { dir =>
      val source = Unpartitioned.source(dir)
      write(source.basePath, Seq(Model("a"), Model("b")))
      assert(IfPresent(source).readIfPresent.isDefined)
    }
  }

  test("unpartitioned path written with zero rows is present") {
    withTempDir { dir =>
      val source = Unpartitioned.source(dir)
      write(source.basePath, Seq.empty[Model])
      assert(IfPresent(source).readIfPresent.isDefined)
    }
  }

  test("hive partition is present only when written") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      write(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      val ifPresent = IfPresent[ByDate.Source](source)
      assert(
        ifPresent.asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).map(_.values.compute) ==
          Some(Seq(Model("a")))
      )
      assert(ifPresent.asDatasetIfPresent(Partitioner.Hive.fromValue(Date(2))).isEmpty)
    }
  }

  test("unpartitioned path with data but without success marker is absent") {
    withTempDir { dir =>
      val source = Unpartitioned.source(dir)
      writeIncomplete(source.basePath, Seq(Model("a")))
      assert(IfPresent(source).readIfPresent.isEmpty)
    }
  }

  test("hive partition with data but without success marker is absent") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      writeIncomplete(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      assert(IfPresent(source).asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).isEmpty)
    }
  }

  test("only complete partitions are read") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      write(Partitioner.Hive.fromValue(DateAndOther(1, "x")).path(source.basePath), Seq(Model("a")))
      writeIncomplete(Partitioner.Hive.fromValue(DateAndOther(1, "y")).path(source.basePath), Seq(Model("b")))
      val read =
        IfPresent(source).asDatasetIfPresent(Partitioner.Hive.fromSeqs[DateAndOther]((Seq(1), Seq())))
      assert(read.map(_.values.compute) == Some(Seq(Model("a"))))
      assert(read.map(_.withPartitionValues.compute) == Some(Seq(DateAndOther(1, "x") -> Model("a"))))
    }
  }

  test("partitions written below the partitions of the read are absent") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      write(Partitioner.Hive.fromValue(DateAndOther(1, "x")).path(source.basePath), Seq(Model("a")))
      val byDate = IfPresent(Source.Path[Model, Partitioner.Hive[Date]](source.basePath))
      assert(byDate.asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).isEmpty)
    }
  }

  test("hive partition below a base path that does not exist is absent") {
    withTempDir { dir =>
      assert(IfPresent(ByDate.source(dir)).asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).isEmpty)
    }
  }

  test("hive partition written with zero rows is present and empty") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      write(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq.empty[Model])
      assert(
        IfPresent(source).asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).map(_.values.compute) ==
          Some(Seq.empty)
      )
    }
  }

  test("hive partition that is an empty directory is absent") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      Files.createDirectories(
        java.nio.file.Path.of(Partitioner.Hive.fromValue(Date(1)).path(source.basePath))
      )
      assert(IfPresent(source).asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).isEmpty)
    }
  }

  test("readIfPresent on a hive source without partition values") {
    withTempDir { dir =>
      object Table extends PathTable[Model, Partitioner.Hive[EmptyTuple]] {
        def prefix = "empty-tuple"
      }
      val source = Table.source(dir)
      assert(IfPresent(source).readIfPresent.isEmpty)
      write(source.basePath, Seq(Model("a")))
      assert(IfPresent(source).readIfPresent.map(_.compute) == Some(Seq(Model("a"))))
    }
  }

  test("latest is absent without a partition on or before the run date") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      write(Partitioner.Hive.fromValue(Date(5)).path(source.basePath), Seq(Model("a")))
      val latest = IfPresent(Latest[ByDate.Source, Int](source))
      assert(latest.readLatestIfPresent(4).isEmpty)
      assert(latest.readLatestWithPartitionsIfPresent(4).isEmpty)
    }
  }

  test("latest is present with a partition on or before the run date") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      write(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      write(Partitioner.Hive.fromValue(Date(3)).path(source.basePath), Seq(Model("b")))
      val latest = IfPresent(Latest[ByDate.Source, Int](source))
      assert(latest.readLatestIfPresent(2).map(_.compute) == Some(Seq(Model("a"))))
      assert(latest.readLatestWithPartitionsIfPresent(5).map(_.compute) == Some(Seq(Date(3) -> Model("b"))))
    }
  }

  test("latest falls back to the newest complete partition") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      write(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      writeIncomplete(Partitioner.Hive.fromValue(Date(2)).path(source.basePath), Seq(Model("b")))
      val latest = IfPresent(Latest[ByDate.Source, Int](source))
      assert(latest.readLatestWithPartitionsIfPresent(5).map(_.compute) == Some(Seq(Date(1) -> Model("a"))))
    }
  }

  test("latest reads only the complete partitions of the newest complete date") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      write(Partitioner.Hive.fromValue(DateAndOther(1, "x")).path(source.basePath), Seq(Model("a")))
      writeIncomplete(Partitioner.Hive.fromValue(DateAndOther(1, "y")).path(source.basePath), Seq(Model("b")))
      val latest = IfPresent(Latest[ByDateAndOther.Source, Int](source))
      assert(latest.readLatestIfPresent(5).map(_.compute) == Some(Seq(Model("a"))))
    }
  }

  test("latest with an override date of an incomplete partition is absent") {
    withTempDir { dir =>
      val source = ByDate.source(dir)
      write(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      writeIncomplete(Partitioner.Hive.fromValue(Date(2)).path(source.basePath), Seq(Model("b")))
      val latest = IfPresent(Latest[ByDate.Source, Int](source, overrideDate = Some(2)))
      assert(latest.readLatestIfPresent(5).isEmpty)
    }
  }

  test("latest is absent when the base path does not exist") {
    withTempDir { dir =>
      assert(
        IfPresent(Latest[ByDate.Source, Int](ByDate.source(s"$dir/missing"))).readLatestIfPresent(1).isEmpty
      )
    }
  }

  test("latest for each partition is absent without a partition on or before the run date") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      write(Partitioner.Hive.fromValue(DateAndOther(5, "x")).path(source.basePath), Seq(Model("a")))
      val latest = IfPresent(Latest[ByDateAndOther.Source, Int](source))
      val values = latest.readLatestForEachPartitionIfPresent(4)
      val withPartitions = latest.readLatestForEachPartitionWithPartitionsIfPresent(4)
      assert(values.isEmpty)
      assert(withPartitions.isEmpty)
    }
  }

  test("latest for each partition is present with a partition on or before the run date") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      write(Partitioner.Hive.fromValue(DateAndOther(1, "x")).path(source.basePath), Seq(Model("a")))
      write(Partitioner.Hive.fromValue(DateAndOther(2, "y")).path(source.basePath), Seq(Model("b")))
      write(Partitioner.Hive.fromValue(DateAndOther(3, "y")).path(source.basePath), Seq(Model("c")))
      val latest = IfPresent(Latest[ByDateAndOther.Source, Int](source))
      val values = latest.readLatestForEachPartitionIfPresent(2)
      val withPartitions = latest.readLatestForEachPartitionWithPartitionsIfPresent(2)
      assert(values.map(_.compute.toSet) == Some(Set(1 -> Model("a"), 2 -> Model("b"))))
      assert(
        withPartitions.map(_.compute.toSet) ==
          Some(Set(DateAndOther(1, "x") -> Model("a"), DateAndOther(2, "y") -> Model("b")))
      )
    }
  }

  test("latest for each partition falls back to the newest complete partition") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      write(Partitioner.Hive.fromValue(DateAndOther(1, "x")).path(source.basePath), Seq(Model("a")))
      writeIncomplete(Partitioner.Hive.fromValue(DateAndOther(2, "x")).path(source.basePath), Seq(Model("b")))
      write(Partitioner.Hive.fromValue(DateAndOther(2, "y")).path(source.basePath), Seq(Model("c")))
      val latest = IfPresent(Latest[ByDateAndOther.Source, Int](source))
      val withPartitions = latest.readLatestForEachPartitionWithPartitionsIfPresent(5)
      assert(
        withPartitions.map(_.compute.toSet) ==
          Some(Set(DateAndOther(1, "x") -> Model("a"), DateAndOther(2, "y") -> Model("c")))
      )
    }
  }

  test("latest for each partition is absent without a complete partition") {
    withTempDir { dir =>
      val source = ByDateAndOther.source(dir)
      writeIncomplete(Partitioner.Hive.fromValue(DateAndOther(1, "x")).path(source.basePath), Seq(Model("a")))
      val latest = IfPresent(Latest[ByDateAndOther.Source, Int](source))
      val values = latest.readLatestForEachPartitionIfPresent(5)
      assert(values.isEmpty)
    }
  }

  test("table completion is passed to its sources") {
    assert(ExternalByDate.source("/data").completion == Completion.AnyDataFile)
    assert(ByDate.source("/data").completion == Completion.SuccessMarker)
  }

  test("any data file: unpartitioned path with data but without success marker is present") {
    withTempDir { dir =>
      val source = ExternalUnpartitioned.source(dir)
      writeIncomplete(source.basePath, Seq(Model("a")))
      assert(IfPresent(source).readIfPresent.isDefined)
    }
  }

  test("any data file: unpartitioned path that is an empty directory is absent") {
    withTempDir { dir =>
      val source = ExternalUnpartitioned.source(dir)
      Files.createDirectories(java.nio.file.Path.of(source.basePath))
      assert(IfPresent(source).readIfPresent.isEmpty)
    }
  }

  test("any data file: unpartitioned path that does not exist is absent") {
    withTempDir { dir =>
      assert(IfPresent(ExternalUnpartitioned.source(s"$dir/missing")).readIfPresent.isEmpty)
    }
  }

  test("any data file: only partitions with data files are read") {
    withTempDir { dir =>
      val source = ExternalByDate.source(dir)
      writeIncomplete(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      Files.createDirectories(
        java.nio.file.Path.of(Partitioner.Hive.fromValue(Date(2)).path(source.basePath))
      )
      val read = IfPresent(source).asDatasetIfPresent(Partitioner.Hive.unfixed[Date])
      assert(read.map(_.withPartitionValues.compute) == Some(Seq(Date(1) -> Model("a"))))
      assert(IfPresent(source).asDatasetIfPresent(Partitioner.Hive.fromValue(Date(2))).isEmpty)
    }
  }

  test("any data file: latest falls back to the newest partition with data files") {
    withTempDir { dir =>
      val source = ExternalByDate.source(dir)
      writeIncomplete(Partitioner.Hive.fromValue(Date(1)).path(source.basePath), Seq(Model("a")))
      Files.createDirectories(
        java.nio.file.Path.of(Partitioner.Hive.fromValue(Date(2)).path(source.basePath))
      )
      val latest = IfPresent(Latest[ExternalByDate.Source, Int](source))
      assert(latest.readLatestWithPartitionsIfPresent(5).map(_.compute) == Some(Seq(Date(1) -> Model("a"))))
      assert(latest.readLatestIfPresent(0).isEmpty)
    }
  }

  test("partitioned test source is present only for matching partitions") {
    val source = IfPresent[ByDate.Source](Source.Test(Date(1) -> Seq(Model("a"))))
    assert(
      source.asDatasetIfPresent(Partitioner.Hive.fromValue(Date(1))).map(_.values.compute) ==
        Some(Seq(Model("a")))
    )
    assert(source.asDatasetIfPresent(Partitioner.Hive.fromValue(Date(2))).isEmpty)
  }

  test("fixed test source is present") {
    val empty = IfPresent[Unpartitioned.Source](Source.Test(Seq.empty, FileMetadata("")))
    assert(empty.readIfPresent.map(_.compute) == Some(Seq.empty))
  }

  test("ArgsParser serializes and parses exactly like the bare source") {
    val bare = ArgsWithSource(Unpartitioned.source("/data"), Some(ByDate.source("/other")))
    val wrapped = ArgsWithIfPresent(IfPresent(bare.source), bare.optional.map(IfPresent(_)))
    val serialized = ArgsParser.serialize(bare)
    assert(ArgsParser.serialize(wrapped) == serialized)
    assert(ArgsParser.parse[ArgsWithIfPresent](serialized) == Right(wrapped))
  }

  test("ArgsParser treats a missing optional IfPresent source like a missing optional source") {
    val bare = ArgsWithSource(Unpartitioned.source("/data"), None)
    val wrapped = ArgsWithIfPresent(IfPresent(bare.source), None)
    val serialized = ArgsParser.serialize(bare)
    assert(ArgsParser.serialize(wrapped) == serialized)
    assert(ArgsParser.parse[ArgsWithIfPresent](serialized) == Right(wrapped))
  }

  test("ArgsParser serializes and parses IfPresent Latest exactly like Latest") {
    val bare = ArgsWithLatest(Latest(ByDate.source("/data"), overrideDate = Some(3)))
    val wrapped = ArgsWithIfPresentLatest(IfPresent(bare.source))
    val serialized = ArgsParser.serialize(bare)
    assert(ArgsParser.serialize(wrapped) == serialized)
    assert(ArgsParser.parse[ArgsWithIfPresentLatest](serialized) == Right(wrapped))
  }
}

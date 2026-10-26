package com.choreograph.tyda.table

import com.choreograph.tyda.Codec
import com.choreograph.tyda.Comparable
import com.choreograph.tyda.Dataset
import com.choreograph.tyda.Defaults
import com.choreograph.tyda.Expr
import com.choreograph.tyda.Groupable
import com.choreograph.tyda.Remover
import com.choreograph.tyda.Selector
import com.choreograph.tyda.aggregates.collect
import com.choreograph.tyda.aggregates.max
import com.choreograph.tyda.functions.raiseError
import com.choreograph.tyda.table.ArgsParser.Result

/** Helper class for reading the latest partition of a source.
  *
  * This class is intended to be used inside a args case class and provides a
  * argument that can override resolving the date and force a specific date. The
  * intent of this is to make rerunning a job with an exact date possible.
  * Currently is required to use this class when reading the latest release form
  * a table.
  */
final case class Latest[S <: Source[?, ?], Date](source: S, overrideDate: Option[Date] = None)

object Latest {
  extension [M, Date: Codec: Comparable, PartitionValue: Codec: Selector.To[Date]](
      latest: Latest[Source[M, Partitioner.Hive[PartitionValue]], Date]
  )(using
      decoder: Partitioner.Determinator[PartitionValue, Partitioner.Hive[PartitionValue]],
      creator: Partitioner.Creator[PartitionValue, Partitioner.Hive[PartitionValue]]
  ) {

    /** Determine the latest date partition but no later than `runDate`.
      */
    def latestDate(runDate: Date): Dataset.Single[Option[Date]] =
      latestDateIn(latest.overrideDate, latest.source.asPartitionDataset(creator.unfixed), runDate)
  }

  private def latestDateIn[Date: Codec: Comparable, PartitionValue: Selector.To[Date]](
      overrideDate: Option[Date],
      partitions: Dataset[PartitionValue],
      runDate: Date
  ): Dataset.Single[Option[Date]] =
    overrideDate match {
      case Some(overrideDate) => Dataset.single(Some(overrideDate))
      case None => partitions.select(_.select[Date]).where(_ <= runDate).aggregate(max)
    }

  /** The partitions that an `…IfPresent` read may read, see [[IfPresent]]. */
  private def completePartitions[PartitionValue: Codec](
      source: Source[?, Partitioner.Hive[PartitionValue]]
  )(using
      decoder: Partitioner.Determinator[PartitionValue, Partitioner.Hive[PartitionValue]],
      creator: Partitioner.Creator[PartitionValue, Partitioner.Hive[PartitionValue]]
  ): Dataset[PartitionValue] =
    source match {
      case path: Source.Path[?, Partitioner.Hive[PartitionValue]] =>
        IfPresent.completePartitions(path, creator.unfixed)
      case _ => source.asPartitionDataset(creator.unfixed)
    }

  private def latestDateForEachPartitionIn[Date: Comparable, PartitionValue: Remover.Of[
    Date
  ] as r: Selector.To[Date]](partitions: Dataset[PartitionValue], runDate: Date)(using
      Groupable[r.Out]
  ): Dataset[(r.Out, Date)] =
    partitions
      .where(_.select[Date] <= runDate)
      .groupByKey(_.remove[Date])
      .selectValues(_.select[Date])
      .aggregateValue(max)
      .pairs

  extension [M: Codec, Date: Codec: Comparable, PartitionValue: Codec: Selector.To[Date]](
      latest: Latest[Source[M, Partitioner.Hive[PartitionValue]], Date]
  )(using
      decoder: Partitioner.Determinator[PartitionValue, Partitioner.Hive[PartitionValue]],
      creator: Partitioner.Creator[PartitionValue, Partitioner.Hive[PartitionValue]]
  ) {

    /** Read the latest date partition but no later than `runDate`.
      */
    def readLatestWithPartitions(runDate: Date): Dataset[(PartitionValue, M)] = {
      val latestDateExpr: Expr[Date] = latest
        .latestDate(runDate)
        .value
        .getOrElse(raiseError[Date](s"No partitions found before or on ${runDate} for ${latest.source}"))
      latest
        .source
        .asDataset(creator.unfixed)
        .withPartitionValues
        .where(v => latestDateExpr == v._1.select[Date])
    }

    def readLatest(runDate: Date): Dataset[M] = readLatestWithPartitions(runDate).select(_._2)
  }

  extension [M: Codec, Date: Codec: Comparable, PartitionValue: Codec: Selector.To[Date]](
      ifPresent: IfPresent[Latest[Source[M, Partitioner.Hive[PartitionValue]], Date]]
  )(using
      decoder: Partitioner.Determinator[PartitionValue, Partitioner.Hive[PartitionValue]],
      creator: Partitioner.Creator[PartitionValue, Partitioner.Hive[PartitionValue]]
  )(using check: Presence.Check) {

    /** Like [[readLatestWithPartitions]], but only reads complete partitions,
      * see [[IfPresent]]. `None` if there is no complete partition on or before
      * `runDate`.
      */
    def readLatestWithPartitionsIfPresent(runDate: Date): Option[Dataset[(PartitionValue, M)]] = {
      val latest = ifPresent.unwrap
      val complete = completePartitions(latest.source)
      val latestDate = latestDateIn(latest.overrideDate, complete, runDate).value
      val partitions = complete.where(p => latestDate.contains(p.select[Date]))
      Option.when(check(
        IfPresent.nonEmpty(partitions)
      ))(IfPresent.restrictTo(latest.source.asDataset(creator.unfixed), partitions).withPartitionValues)
    }

    /** Like [[readLatest]], but only reads complete partitions, see
      * [[IfPresent]]. `None` if there is no complete partition on or before
      * `runDate`.
      */
    def readLatestIfPresent(runDate: Date): Option[Dataset[M]] =
      readLatestWithPartitionsIfPresent(runDate).map(_.select(_._2))
  }

  extension [M: Codec, Date: Codec: Comparable, PartitionValue: Codec: Remover.Of[Date] as r: Selector.To[
    Date
  ]](latest: Latest[Source[M, Partitioner.Hive[PartitionValue]], Date])(using
      decoder: Partitioner.Determinator[PartitionValue, Partitioner.Hive[PartitionValue]],
      creator: Partitioner.Creator[PartitionValue, Partitioner.Hive[PartitionValue]]
  )(using Groupable[r.Out], Codec[r.Out]) {

    /** Read the latest date partition for each partition but no later than
      * `runDate`.
      */
    def readLatestForEachPartitionWithPartitions(runDate: Date): Dataset[(PartitionValue, M)] =
      readLatestForEachPartitionWithPartitionsIn(latest.source.asPartitionDataset(creator.unfixed), runDate)

    def readLatestForEachPartition(runDate: Date): Dataset[(Date, M)] =
      readLatestForEachPartitionWithPartitions(runDate).select { case Expr(partition, model) =>
        (partition.select[Date], model)
      }

    private[table] def readLatestForEachPartitionWithPartitionsIn(
        partitions: Dataset[PartitionValue],
        runDate: Date
    ): Dataset[(PartitionValue, M)] = {
      val latestDate = latestDateForEachPartitionIn[Date, PartitionValue](partitions, runDate)
        .aggregate(collect)
        .value
        .getOrElse(raiseError[Seq[(r.Out, Date)]](s"No partitions found before or on ${runDate} for ${latest
            .source}"))
        .toMap
      latest
        .source
        .asDataset(creator.unfixed)
        .withPartitionValues
        .where { case Expr(p, _) => latestDate.get(p.remove[Date]).contains(p.select[Date]) }
    }
  }

  extension [M: Codec, Date: Codec: Comparable, PartitionValue: Codec: Remover.Of[Date] as r: Selector.To[
    Date
  ]](ifPresent: IfPresent[Latest[Source[M, Partitioner.Hive[PartitionValue]], Date]])(using
      decoder: Partitioner.Determinator[PartitionValue, Partitioner.Hive[PartitionValue]],
      creator: Partitioner.Creator[PartitionValue, Partitioner.Hive[PartitionValue]]
  )(using Groupable[r.Out], Codec[r.Out])(using check: Presence.Check) {

    /** Like [[readLatestForEachPartitionWithPartitions]], but only reads
      * complete partitions, see [[IfPresent]]. So each partition falls back to
      * its latest complete date partition. `None` if there is no complete
      * partition on or before `runDate`.
      */
    def readLatestForEachPartitionWithPartitionsIfPresent(
        runDate: Date
    ): Option[Dataset[(PartitionValue, M)]] = {
      val latest = ifPresent.unwrap
      val complete = completePartitions(latest.source)
      val latestDates = latestDateForEachPartitionIn[Date, PartitionValue](complete, runDate)
      Option.when(check(
        IfPresent.nonEmpty(latestDates)
      ))(latest.readLatestForEachPartitionWithPartitionsIn(complete, runDate))
    }

    /** Like [[readLatestForEachPartition]], but only reads complete partitions,
      * see [[IfPresent]]. `None` if there is no complete partition on or before
      * `runDate`.
      */
    def readLatestForEachPartitionIfPresent(runDate: Date): Option[Dataset[(Date, M)]] =
      readLatestForEachPartitionWithPartitionsIfPresent(runDate).map(_.select { case Expr(partition, model) =>
        (partition.select[Date], model)
      })
  }

  private final case class OnlyDate[Date](overrideDate: Option[Date] = None)

  given [M, P <: Partitioner, S <: Source[M, P]: ArgsParser as sourceParser, Date: ArgsParser.Arg]
      : ArgsParser[Latest[S, Date]] with {
    private val dateParser = ArgsParser[OnlyDate[Date]]
    private def dateDefault(default: Option[Latest[S, Date]]): Option[OnlyDate[Date]] =
      default.map(d => OnlyDate(d.overrideDate))
    def parse(
        path: Option[String],
        args: ParsedArgs,
        default: Option[Latest[S, Date]]
    ): (ParsedArgs, Result[Latest[S, Date]]) = {
      val (argsAfterSource, resultSource) = sourceParser.parse(path, args, default.map(_.source))
      val (finalArgs, resultDate) = dateParser.parse(path, argsAfterSource, dateDefault(default))
      (finalArgs, ArgsParser.combine(resultSource, resultDate, (s, d) => Latest(s, d.overrideDate)))
    }
    def serialize(
        path: Option[String],
        t: Latest[S, Date],
        default: Option[Latest[S, Date]],
        templateTag: Option[String]
    ): List[String] =
      val dateSerialized =
        dateParser.serialize(path, OnlyDate(t.overrideDate), dateDefault(default), templateTag)
      sourceParser.serialize(path, t.source, default.map(_.source), templateTag) ++ dateSerialized
    def help(path: Option[String], default: Option[Latest[S, Date]]): ArgsParser.HelpInfo =
      val sourceHelp = sourceParser.help(path, default.map(_.source))
      val dateHelp = dateParser.help(path, dateDefault(default))
      ArgsParser.HelpInfo.Arguments(Seq(sourceHelp, dateHelp))
  }

}

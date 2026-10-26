package com.choreograph.tyda.table

import com.choreograph.tyda.Codec
import com.choreograph.tyda.Dataset
import com.choreograph.tyda.Expr
import com.choreograph.tyda.aggregates.collect
import com.choreograph.tyda.aggregates.count

/** A job argument whose data may be absent at runtime, for example because the
  * job that writes it failed.
  *
  * The wrapped value can not be accessed directly. Instead each read has an
  * `…IfPresent` sibling taking the same arguments, that returns `None` when the
  * read would find no data. This forces the job to handle the absent case.
  *
  * Presence is decided by listing partitions or files, not by counting rows:
  *   - A [[Source.Path]] partition is complete if its directory contains a
  *     [[Dataset.SuccessMarker]], which the runners write after all data. The
  *     read is restricted to the complete partitions matching the read
  *     partitions, and is present if there is at least one. A partition written
  *     with zero rows is therefore present and reads as `Some` of an empty
  *     Dataset. A partition left behind by a failed write is skipped, and a
  *     base path that does not exist is absent.
  *   - A [[Source.Table]] partitioned by [[Partitioner.Hive]] is present if a
  *     partition matching the read partitions exists. For other partitioners
  *     the table must contain at least one row matching the read partitions.
  *   - A [[Source.Test]] with fixed values is always present. One with
  *     partitioned values is present if a partition matches the read
  *     partitions.
  *   - [[Latest]] reads the newest complete partition on or before the run
  *     date, or on the override date if one is given. The per-partition
  *     variants read the newest complete partition for each partition value.
  *
  * Markers are only looked for at the depth of the partitioner of the read: the
  * marker of a [[Partitioner.None]] source is in its base directory, and the
  * markers of a [[Partitioner.Hive]] source are in the directories of its
  * innermost partition. Data written below the partitions of the read, e.g.
  * `date=…/supplier=…/` read as `date=…/`, therefore counts as absent.
  *
  * Stale data counts as present. A source that is overwritten every run still
  * holds the data of the previous run after the writer failed, and [[Latest]]
  * falls back to the newest complete partition. Both match what the normal read
  * would return, except that the normal read also reads incomplete partitions.
  *
  * [[ArgsParser]] and [[SourceSinkTraversal]] are transparent, except that
  * [[SourceSinkTraversal.sources]] marks the wrapped sources with
  * [[SourceAndModelName.ifPresent]].
  */
opaque type IfPresent[S] = S

object IfPresent {
  def apply[S](value: S): IfPresent[S] = value

  extension [S](ifPresent: IfPresent[S]) private[table] def unwrap: S = ifPresent

  /** Whether reading partitions `p` of `source` would find data.
    *
    * This is the predicate behind all `…IfPresent` reads. Libraries that define
    * `…IfPresent` siblings for their own read extensions should build them on
    * [[asDatasetIfPresent]], which also restricts the read to complete
    * partitions.
    */
  def present[M: Codec, V: Codec, P <: Partitioner: Partitioner.Determinator.Into[V] as decoder](
      source: IfPresent[Source[M, P]],
      p: P
  ): Dataset.Single[Boolean] =
    source match {
      case Source.Path(basePath, _, _, _, _) => nonEmpty(completePartitions[V, P](basePath, p))
      case Source.Table(identifier, location) => p match {
          case _: Partitioner.Hive[?] =>
            nonEmpty(Dataset.readTablePartitions[V](identifier, location).where(decoder.predicate(p)))
          case _ => nonEmpty(
              Dataset
                .readTable[V, M](identifier, location)
                .where { case Expr(v, _) => decoder.predicate(p)(v) }
            )
        }
      case Source.Test(TestValues.Fixed(_), _) => Dataset.single(true)
      case Source.Test(TestValues.Partitioned(dataMap), _) =>
        Dataset.single(Source.matchingValues(dataMap, p).nonEmpty)
    }

  /** The partitions matching `p` below `basePath` that contain a
    * [[Dataset.SuccessMarker]].
    */
  private[table] def completePartitions[V: Codec, P <: Partitioner](basePath: String, p: P)(using
      decoder: Partitioner.Determinator[V, P]
  ): Dataset[V] = Dataset.readFilePaths(p.path(basePath), Dataset.SuccessMarker).select(_.udf(decoder.decode))

  /** Restricts `read` to the partitions in `partitions`. */
  private[table] def restrictTo[V, M](
      read: ReadDatasetWrapper[V, M],
      partitions: Dataset[V]
  ): ReadDatasetWrapper[V, M] = {
    val values = partitions.aggregate(collect).value
    read.where(v => values.exists(_.contains(v)))
  }

  private[table] def nonEmpty[T](ds: Dataset[T]): Dataset.Single[Boolean] =
    ds.limit(1).aggregate(_ => count()).selectValue(_.exists(_ > 0L))

  extension [M, V, P <: Partitioner](
      ifPresent: IfPresent[Source[M, P]]
  )(using Partitioner.Determinator[V, P], Codec[M]) {

    /** Like [[Source.asDataset]], but `None` if reading `p` would find no data.
      *
      * A [[Source.Path]] is only read from complete partitions.
      */
    def asDatasetIfPresent(
        p: P
    )(using Codec[V])(using check: Presence.Check): Option[ReadDatasetWrapper[V, M]] =
      Option.when(check(present[M, V, P](ifPresent, p))) {
        val read = ifPresent.asDataset(p)
        ifPresent match {
          case Source.Path(basePath, _, _, _, _) if p.partitions.nonEmpty =>
            restrictTo(read, completePartitions[V, P](basePath, p))
          case _ => read
        }
      }
  }

  /** Gives `IfPresent[S]` the type class instance of `S`.
    *
    * This is for libraries whose type classes should treat `IfPresent[S]`
    * exactly like `S`. It must not be used to get at the wrapped value.
    */
  def liftInstance[F[_], S](instance: F[S]): F[IfPresent[S]] = instance

  given [S: ArgsParser as parser]: ArgsParser[IfPresent[S]] = liftInstance(parser)

  given optionArgsParser[S](using parser: ArgsParser[Option[S]]): ArgsParser[Option[IfPresent[S]]] =
    liftInstance[[X] =>> ArgsParser[Option[X]], S](parser)

  given [S: SourceSinkTraversal as inner]: SourceSinkTraversal[IfPresent[S]] with {
    def mapSources(f: SourceSinkTraversal.SourceMapper): IfPresent[S] => IfPresent[S] = inner.mapSources(f)
    override def mapSourcesInContext(
        f: SourceSinkTraversal.ContextualSourceMapper,
        ifPresent: Boolean
    ): IfPresent[S] => IfPresent[S] = inner.mapSourcesInContext(f, ifPresent = true)
    def mapSinks(f: SourceSinkTraversal.SinkMapper): IfPresent[S] => IfPresent[S] = inner.mapSinks(f)
  }
}

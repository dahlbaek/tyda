package com.choreograph.tyda.table

/** How an `…IfPresent` read decides which partitions of a [[Source.Path]] are
  * complete, see [[IfPresent]].
  */
enum Completion {

  /** A partition is complete iff it contains a
    * [[com.choreograph.tyda.Dataset.SuccessMarker]].
    */
  case SuccessMarker

  /** A partition is complete iff it contains a file matching the
    * `filenameGlobFilter` of the source.
    */
  case AnyDataFile
}

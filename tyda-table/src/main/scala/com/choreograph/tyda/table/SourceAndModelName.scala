package com.choreograph.tyda.table

import com.choreograph.tyda.TypeName

/** @param ifPresent
  *   whether the source is nested inside an [[IfPresent]], at any depth
  */
final case class SourceAndModelName[M](source: Source[M, ?], name: TypeName[M], ifPresent: Boolean = false)

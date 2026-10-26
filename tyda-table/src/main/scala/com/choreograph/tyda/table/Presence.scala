package com.choreograph.tyda.table

import com.choreograph.tyda.Dataset
import com.choreograph.tyda.Runner

object Presence {

  /** Evaluates presence predicates such as [[IfPresent.present]] eagerly. */
  trait Check {
    def apply(present: Dataset.Single[Boolean]): Boolean
  }

  object Check {
    def apply(runner: Runner): Check = runner.collectValue(_)
  }
}

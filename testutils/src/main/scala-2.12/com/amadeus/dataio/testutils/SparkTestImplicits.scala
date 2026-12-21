package com.amadeus.dataio.testutils

import org.apache.spark.sql.{SQLContext, SQLImplicits, SparkSession}

/** Spark 3.x flavour: SQLImplicits only needs a SQLContext. */
trait SparkTestImplicits {

  implicit def sparkSession: SparkSession

  object sparkTestImplicits extends SQLImplicits with Serializable {
    protected override def _sqlContext: SQLContext = sparkSession.sqlContext
  }
}

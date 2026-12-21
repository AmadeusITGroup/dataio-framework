package com.amadeus.dataio.testutils

import org.apache.spark.rdd.RDD
import scala.language.implicitConversions
import org.apache.spark.sql.{Dataset, DatasetHolder, Encoder, SQLImplicits, SparkSession}

/** Spark 4.x flavour: SQLImplicits needs a SparkSession and the Seq/RDD conversions implemented. */
trait SparkTestImplicits {

  implicit def sparkSession: SparkSession

  object sparkTestImplicits extends SQLImplicits with Serializable {
    override protected def session: SparkSession = sparkSession

    override implicit def localSeqToDatasetHolder[T: Encoder](s: scala.collection.immutable.Seq[T]): DatasetHolder[T] =
      holder(sparkSession.createDataset(s))

    override implicit def rddToDatasetHolder[T: Encoder](rdd: RDD[T]): DatasetHolder[T] =
      holder(sparkSession.createDataset(rdd))

    private def holder[T](ds: Dataset[T]): DatasetHolder[T] = new DatasetHolder[T] {
      override def toDS(): Dataset[T] = ds
      override def toDF(): org.apache.spark.sql.DataFrame = ds.toDF()
      override def toDF(colNames: String*): org.apache.spark.sql.DataFrame = ds.toDF(colNames: _*)
    }
  }
}

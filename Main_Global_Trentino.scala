package worst_performance

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StringType

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

object Main_Global_Trentino extends App {

  val spark = SparkSession.builder()
    .master("local[*]")
    .appName("CreateSparkSession")
    .getOrCreate();

  spark.sparkContext.setLogLevel("ERROR")

  val time = LocalDateTime.now()
  val time0 = DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm:ss ").format(time)
  val timeIniziale = DateTimeFormatter.ofPattern("HH:mm:ss ").format(time)

  println("DATE_TIME: " + time0);
  println("HH:mm:ss " + timeIniziale)

  val df_tralicci_clean = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/parziali/Tralicci_Clean/tralicci_Clean.csv")

  val df_tralicci_meteo_2016 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/parziali/Tralicci_Meteo_2016/glob_met_2016.csv")

  //df_tralicci_meteo_2016.show(25)

  val df_tralicci_meteo_2017 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/parziali/Tralicci_Meteo_2017/glob_met_2017.csv")

  val df_tralicci_meteo_2018 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/parziali/Tralicci_Meteo_2018/glob_met_2018.csv")

  val df_tralicci_meteo_2019 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/parziali/Tralicci_Meteo_2019/glob_met_2019.csv")

  val df_tralicci_meteo_2020 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/parziali/Tralicci_Meteo_2020/glob_met_2020.csv")

  /**
   *
   * PER FARE UN DATA FRAME TRA TUTTI E 5 GLI ANNI CON I TRALICCI ABBIAMO IPOTIZZATO UNA SEQUENZA TEMPORALE DI 5 JOIN
   * CHE SI INNESTANO A DUE A DUE PER RIDURRE LA COMPLESSITA' DELL'ELABORAZIONE, SALVARE IL JOIN IN UNA VAL PER POI JOINARLO
   * CON UN ALTRA VAL RISULTANTE DA UN ALTRO JOIN A DUE A DUE E COSI VIA.
   *
   */

  df_tralicci_clean.createOrReplaceTempView("tb_tralicci")

  df_tralicci_meteo_2016.createOrReplaceTempView("tb_trentino_2016")
  df_tralicci_meteo_2017.createOrReplaceTempView("tb_trentino_2017")
  df_tralicci_meteo_2018.createOrReplaceTempView("tb_trentino_2018")
  df_tralicci_meteo_2019.createOrReplaceTempView("tb_trentino_2019")
  df_tralicci_meteo_2020.createOrReplaceTempView("tb_trentino_2020")


  val df_tralicci_2016_trentino = spark.sql(
    """
      |select v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |from tb_trentino_2016 v
      |join tb_tralicci tr
      |on v.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.40 and 45.88 and tr.Longitudine between 11.88 and 12.68
      |group by v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |order by v.Data asc
      |""".stripMargin
  )

  //val size5 = df_tralicci_2016_trentino.count()
  //println("COUNT 2016 trentino: " + size5);

  val df_tralicci_2017_trentino = spark.sql(
    """
      |select v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |from tb_trentino_2017 v
      |join tb_tralicci tr
      |on v.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.40 and 45.88 and tr.Longitudine between 11.88 and 12.68
      |group by v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |order by v.Data asc
      |""".stripMargin
  )

  //val size6 = df_tralicci_2017_trentino.count()
  //println("COUNT 2017 trentino: " + size6);

  //UNISCO I DUE DATA FRAME PER AVERE UN DF AVENTE UN ARCO TEMPORALE DI 2 ANNI

  val df_union_16_17 = df_tralicci_2017_trentino.union(df_tralicci_2016_trentino)

  val df_tralicci_2018_trentino = spark.sql(
    """
      |select v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |from tb_trentino_2018 v
      |join tb_tralicci tr
      |on v.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.40 and 45.88 and tr.Longitudine between 11.88 and 12.68
      |group by v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |order by v.Data asc
      |""".stripMargin
  )

  val df_tralicci_2019_trentino = spark.sql(
    """
      |select v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |from tb_trentino_2019 v
      |join tb_tralicci tr
      |on v.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.40 and 45.88 and tr.Longitudine between 11.88 and 12.68
      |group by v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |order by v.Data asc
      |""".stripMargin
  )

  val df_union_18_19 = df_tralicci_2018_trentino.union(df_tralicci_2019_trentino)

  val df_tralicci_2020_trentino = spark.sql(
    """
      |select v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |from tb_trentino_2020 v
      |join tb_tralicci tr
      |on v.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.40 and 45.88 and tr.Longitudine between 11.88 and 12.68
      |group by v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |order by v.Data asc
      |""".stripMargin
  )

  val df_union_16_17_18_19 = df_union_16_17.union(df_union_18_19)

  val df_union_16_17_18_19_20 = df_union_16_17_18_19.union(df_tralicci_2020_trentino)

  df_union_16_17_18_19_20.createOrReplaceTempView("tb_union")

  val df_union = spark.sql(
    """
      |select ID_TRALICCIO, Latitudine, Longitudine, Data, Temperatura
      |from tb_union
      |group by ID_TRALICCIO, Latitudine, Longitudine, Data, Temperatura
      |order by Data asc
      |""".stripMargin
  )

  df_union.show(25)

  //val size7 = df_union.count()
  //println("COUNT UNION: " + size7);

  val df1 = df_union.withColumn("Data", col("Data").cast(StringType))
  df1.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/Glob_Meteo_Trentino")
  println("FILE GLOB OK")

  val time16 = LocalDateTime.now()
  val timeFinale = DateTimeFormatter.ofPattern("HH:mm:ss ").format(time16)

  println("ALL JOBS DONE, TIME: " + timeFinale)

}

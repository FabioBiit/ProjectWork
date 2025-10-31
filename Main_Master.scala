package worst_performance

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, regexp_replace, substring}
import org.apache.spark.sql.types.StringType

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

object Main_Master extends App {

  val spark = SparkSession.builder()
    .master("local[*]")
    .appName("CreateSparkSession")
    .getOrCreate();

  spark.sparkContext.setLogLevel("ERROR")

  val time = LocalDateTime.now()
  val time0 = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").format(time)
  val timeIniziale = DateTimeFormatter.ofPattern("HH:mm:ss").format(time)

  println("DATE : " + time0)
  println("TIME : " + timeIniziale)

  /**
   *
   * CREA IL DF TRALICCI LEGGENDO DA FILE CSV
   *
   */

  val df_tralicci = spark.read.option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ";")
    .csv("src/main/resources/dati/tralicci.csv")

  /**
   *
   * PULISCE IL DATA FRAME TRALICCI DALLE VIRGOLE E SELEZIONA UNA SUBSTRING DI LONGITUDINE E LATITUDINE
   * NECESSARIA AD UNIRE I DUE DF CON UN LEFT JOIN
   *
   */

  val df_tralicci_clean = df_tralicci.withColumn("COORD_X", regexp_replace(col("COORD_X"), ",", "."))
    .withColumn("COORD_Y", regexp_replace(col("COORD_Y"), ",", "."))
    .withColumn("COORD_Z", regexp_replace(col("COORD_Z"), ",", "."))
    .withColumn("COORD_X", substring(col("COORD_X"), 0, 5))
    .withColumn("COORD_Y", substring(col("COORD_Y"), 0, 5))
    .withColumnRenamed("COORD_X", "Longitudine")
    .withColumnRenamed("COORD_Y", "Latitudine")
    .withColumnRenamed("COORD_Z", "Altitudine")
    .withColumnRenamed("ID_ELEMENTO", "ID_TRALICCIO")

  //println("DF TRALICCI: "); df_tralicci_clean.show(5)

  val time3 = LocalDateTime.now()
  val time4 = DateTimeFormatter.ofPattern("HH:mm:ss").format(time3)

  println("DF TRALICCI OK, TIME: " + time4 )

  df_tralicci_clean.createOrReplaceTempView("tb_tralicci")

  val df_t = df_tralicci_clean.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/parziali/Tralicci_Clean")
  println("FILE 2016 OK")

  /**
   *
   * CREA DATA FRAME METEO 2016 LEGGENDO DA FILE CSV
   *
   */

  val df_meteo_2016 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/meteo_2016.csv")
    .withColumnRenamed("_c0", "Id")
    .withColumnRenamed("Temperatura (°C)", "Temperatura")


  //println("DF METEO 2016: "); df_meteo_2016.show(50)

  df_meteo_2016.createOrReplaceTempView("tb_meteo_2016")

  /**
   *
   * JOIN TRA DF TRALICCI PULITI E METEO DEL 2016 CON AREA GEOGRAFICA
   * AVENTE TEMPERATURA COMPRESA TRA 16 E 18 GRADI C°
   *
   */

  val df_tralicci_join_meteo_2016 = spark.sql(
    """
      |select ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |from tb_tralicci tr
      |join tb_meteo_2016 mt_16
      |on tr.Latitudine = mt_16.Latitudine and tr.Longitudine = mt_16.Longitudine
      |where mt_16.Temperatura between 16 and 18
      |group by ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |order by Data asc
      |""".stripMargin
  )

  println("Tralicci condizioni meteo 2016: "); //df_tralicci_join_meteo_2016.show(25)

  val time5 = LocalDateTime.now()
  val time6 = DateTimeFormatter.ofPattern("HH:mm:ss").format(time5)

  println("DF METEO 2016 OK, TIME: " + time6 ) ;

  //val size3 = df_tralicci_join_meteo_2016.count()
  //println("COUNT METEO 2016 " + size3)

  /**
   *
   * CREA DATA FRAME METEO 2017 LEGGENDO DA FILE CSV
   *
   */

  val df_meteo_2017 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/meteo_2017.csv")
    .withColumnRenamed("_c0", "Id")
    .withColumnRenamed("Temperatura (°C)", "Temperatura")


  //println("DF METEO 2017: "); df_meteo_2017.show(50)

  df_meteo_2017.createOrReplaceTempView("tb_meteo_2017")

  /**
   *
   * JOIN TRA DF TRALICCI PULITI E METEO DEL 2017 CON AREA GEOGRAFICA
   * AVENTE TEMPERATURA COMPRESA TRA 16 E 18 GRADI C°
   *
   */

  val df_tralicci_join_meteo_2017 = spark.sql(
    """
      |select ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |from tb_tralicci tr
      |join tb_meteo_2017 mt_17
      |on tr.Latitudine = mt_17.Latitudine and tr.Longitudine = mt_17.Longitudine
      |where mt_17.Temperatura between 16 and 18
      |group by ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |order by Data asc
      |""".stripMargin
  )

  println("Tralicci condizioni meteo 2017: "); //df_tralicci_join_meteo_2017.show(25)

  val time7 = LocalDateTime.now()
  val time8 = DateTimeFormatter.ofPattern("HH:mm:ss").format(time7)

  println("DF METEO 2017 OK, TIME: " + time8 ); df_tralicci_join_meteo_2017.count()

  //val size4 = df_tralicci_join_meteo_2017.count()
  //println("COUNT METEO 2017: " + size4)

  /**
   *
   * CREA DATA FRAME METEO 2018 LEGGENDO DA FILE CSV
   *
   */

  val df_meteo_2018 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/meteo_2018.csv")
    .withColumnRenamed("_c0", "Id")
    .withColumnRenamed("Temperatura (°C)", "Temperatura")

  //println("DF METEO 2018: "); df_meteo_2018.show(50)

  /**
   *
   * JOIN TRA DF TRALICCI PULITI E METEO DEL 2018 CON AREA GEOGRAFICA
   * AVENTE TEMPERATURA COMPRESA TRA 16 E 18 GRADI C°
   *
   */

  df_meteo_2018.createOrReplaceTempView("tb_meteo_2018")

  val df_tralicci_join_meteo_2018 = spark.sql(
    """
      |select ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |from tb_tralicci tr
      |join tb_meteo_2018 mt_18
      |on tr.Latitudine = mt_18.Latitudine and tr.Longitudine = mt_18.Longitudine
      |where mt_18.Temperatura between 16 and 18
      |group by ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |order by Data asc
      |""".stripMargin
  )

  //println("Tralicci condizioni meteo 2018: "); df_tralicci_join_meteo_2018.show(50)

  val time9 = LocalDateTime.now()
  val time10 = DateTimeFormatter.ofPattern("HH:mm:ss").format(time9)

  println("DF METEO 2018 OK, TIME: " + time10 )

  /**
   *
   * CREA DATA FRAME METEO 2019 LEGGENDO DA FILE CSV
   *
   */

  val df_meteo_2019 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/meteo_2019.csv")
    .withColumnRenamed("_c0", "Id")
    .withColumnRenamed("Temperatura (°C)", "Temperatura")

  //println("DF METEO 2019: "); df_meteo_2019.show(50)

  /**
   *
   * JOIN TRA DF TRALICCI PULITI E METEO DEL 2019 CON AREA GEOGRAFICA
   * AVENTE TEMPERATURA COMPRESA TRA 16 E 18 GRADI C°
   *
   */

  df_meteo_2019.createOrReplaceTempView("tb_meteo_2019")

  val df_tralicci_join_meteo_2019 = spark.sql(
    """
      |select ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |from tb_tralicci tr
      |join tb_meteo_2019 mt_19
      |on tr.Latitudine = mt_19.Latitudine and tr.Longitudine = mt_19.Longitudine
      |where mt_19.Temperatura between 16 and 18
      |group by ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |order by Data asc
      |""".stripMargin
  )

  //println("Tralicci condizioni meteo 2019: "); df_tralicci_join_meteo_2019.show(50)

  val time11 = LocalDateTime.now()
  val time12 = DateTimeFormatter.ofPattern("HH:mm:ss").format(time11)

  println("DF METEO 2019 OK, TIME: " + time12)

  /**
   *
   * CREA DATA FRAME METEO 2020 LEGGENDO DA FILE CSV
   *
   */

  val df_meteo_2020 = spark.read
    .option("header", true)
    .option("inferSchema", true)
    .option("delimiter", ",")
    .csv("src/main/resources/dati/meteo_2020.csv")
    .withColumnRenamed("_c0", "Id")
    .withColumnRenamed("Temperatura (°C)", "Temperatura")

  //println("DF METEO 2020: "); df_meteo_2020.show(50)

  /**
   *
   * JOIN TRA DF TRALICCI PULITI E METEO DEL 2020 CON AREA GEOGRAFICA
   * AVENTE TEMPERATURA COMPRESA TRA 16 E 18 GRADI C°
   *
   */

  df_meteo_2020.createOrReplaceTempView("tb_meteo_2020")

  val df_tralicci_join_meteo_2020 = spark.sql(
    """
      |select ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |from tb_tralicci tr
      |join tb_meteo_2020 mt_20
      |on tr.Latitudine = mt_20.Latitudine and tr.Longitudine = mt_20.Longitudine
      |where mt_20.Temperatura between 16 and 18
      |group by ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |order by Data asc
      |""".stripMargin
  )

  //println("Tralicci condizioni meteo 2020: "); df_tralicci_join_meteo_2020.show(50)

  val time13 = LocalDateTime.now()
  val time14 = DateTimeFormatter.ofPattern("HH:mm:ss").format(time13)

  println("DF METEO 2020 OK, TIME: " + time14 )


  /**
   *
   * SCRITTURA SU FILE POST ELABORAZIONE TRALICCI JOIN METEO DAL 2016 AL 2020
   *
   */

  try {

    val df1 = df_tralicci_join_meteo_2016.withColumn("Data", col("Data").cast(StringType))
    df1.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/parziali/Tralicci_Meteo_2016")
    println("FILE 2016 OK")

    val df2 = df_tralicci_join_meteo_2017.withColumn("Data", col("Data").cast(StringType))
    df2.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/parziali/Tralicci_Meteo_2017")
    println("FILE 2017 OK")

    val df3 = df_tralicci_join_meteo_2018.withColumn("Data", col("Data").cast(StringType))
    df3.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/parziali/Tralicci_Meteo_2018")
    println("FILE 2018 OK")

    val df4 = df_tralicci_join_meteo_2019.withColumn("Data", col("Data").cast(StringType))
    df4.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/parziali/Tralicci_Meteo_2019")
    println("FILE 2019 OK")

    val df5 = df_tralicci_join_meteo_2020.withColumn("Data", col("Data").cast(StringType))
    df5.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/parziali/Tralicci_Meteo_2020")
    println("FILE 2020 OK")

  } catch {

    case e: Exception => println("FILE GIA' ESISTENTI!")

  }

  val time16 = LocalDateTime.now()
  val timeFinale = DateTimeFormatter.ofPattern("HH:mm:ss").format(time16)

  println("ALL JOBS DONE, TIME: " + timeFinale )

}

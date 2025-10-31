package better_performance

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

object Main_2020 extends App {

  val spark = SparkSession.builder()
    .master("local[*]")
    .appName("CreateSparkSession")
    .getOrCreate();

  spark.sparkContext.setLogLevel("ERROR")

  val time = LocalDateTime.now()
  val time0 = DateTimeFormatter.ofPattern("dd/MM/yyyy").format(time)
  val timeIniziale = DateTimeFormatter.ofPattern("HH:mm:ss").format(time)

  println("DATE: " + time0 + " dd/MM/yyyy");
  println("TIME: " + timeIniziale + " HH:mm:ss")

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


  df_tralicci_clean.createOrReplaceTempView("tb_tralicci")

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

  println("DONE step 1")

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
      |join tb_meteo_2020 mt_16
      |on tr.Latitudine = mt_16.Latitudine and tr.Longitudine = mt_16.Longitudine
      |where mt_16.Temperatura between 16 and 18
      |group by ID_TRALICCIO, tr.Latitudine, tr.Longitudine, Data, Temperatura
      |""".stripMargin
  )

  /**
   *
   * TRALICCI GEOLOCALIZZATI IN UNA MICRO AREA DEL VENETO CON CONDIZIONI METEO DEL 2020
   * AVENTI TEMPERATURE COMPRESE TRA 16 E 18 GRADI C°
   *
   */

  df_tralicci_join_meteo_2020.createOrReplaceTempView("tb_VENETO")

  val df_tralicci_VENETO_meteo_2020 = spark.sql(
    """
      |select v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |from tb_VENETO v
      |join tb_tralicci tr
      |on v.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.40 and 45.88 and tr.Longitudine between 11.88 and 12.68
      |group by v.ID_TRALICCIO, v.Latitudine, v.Longitudine, v.Data, v.Temperatura
      |order by Data asc
      |""".stripMargin
  ).withColumn("REGIONE" , lit("VENETO") )

  println("DONE step 2")

  /**
   *
   * TRALICCI GEOLOCALIZZATI IN UNA MICRO AREA DEL FRIULI CON CONDIZIONI METEO DEL 2020
   * AVENTI TEMPERATURE COMPRESE TRA 16 E 18 GRADI C°
   *
   */

  df_tralicci_join_meteo_2020.createOrReplaceTempView("tb_FRIULI")

  val df_tralicci_FRIULI_meteo_2020 = spark.sql(
    """
      |select f.ID_TRALICCIO, f.Latitudine, f.Longitudine, f.Data, f.Temperatura
      |from tb_FRIULI f
      |join tb_tralicci tr
      |on f.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 45.88 and 46.35 and tr.Longitudine between 12.64 and 13.45
      |group by f.ID_TRALICCIO, f.Latitudine, f.Longitudine, f.Data, f.Temperatura
      |order by f.Data
      |""".stripMargin
  ).withColumn("REGIONE" , lit("FRIULI") )

  println("DONE step 3")

  /**
   *
   * TRALICCI GEOLOCALIZZATI IN UNA MICRO AREA DEL TRENTINO CON CONDIZIONI METEO DEL 2020
   * AVENTI TEMPERATURE COMPRESE TRA 16 E 18 GRADI C°
   *
   */

  df_tralicci_join_meteo_2020.createOrReplaceTempView("tb_TRENTINO")

  val df_tralicci_TRENTINO_meteo_2020 = spark.sql(
    """
      |select t.ID_TRALICCIO, t.Latitudine, t.Longitudine, t.Data, t.Temperatura
      |from tb_TRENTINO t
      |join tb_tralicci tr
      |on t.ID_TRALICCIO = tr.ID_TRALICCIO
      |where tr.Latitudine between 46.04 and 46.52 and tr.Longitudine between 10.81 and 11.62
      |group by t.ID_TRALICCIO, t.Latitudine, t.Longitudine, t.Data, t.Temperatura
      |order by t.Data
      |""".stripMargin
  ).withColumn("REGIONE" , lit("TRENTINO") )

  println("DONE step 4")

  try {

    val df3 = df_tralicci_TRENTINO_meteo_2020.withColumn("Data", col("Data").cast(StringType))
    df3.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/output_test/Tralicci_TR_Meteo_2020")
    println("DONE step 5")
    val df2 = df_tralicci_FRIULI_meteo_2020.withColumn("Data", col("Data").cast(StringType))
    df2.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/output_test/Tralicci_FRI_Meteo_2020")
    println("DONE step 6")
    val df1 = df_tralicci_VENETO_meteo_2020.withColumn("Data", col("Data").cast(StringType))
    df1.repartition(1).write.option("header", true).format("csv").save("src/main/resources/dati/output_test/Tralicci_VE_Meteo_2020")
    println("DONE step 7")

  } catch {

    case e: Exception => println("FILE GIA' ESISTENTI!")

  }

  //println("DF TRALICCI: "); df_tralicci_clean.show(50)

  //println("DF METEO 2020: "); df_meteo_2020.show(50)

  //println("Tralicci condizioni meteo 2020: "); df_tralicci_join_meteo_2020.show(50)

  /**
   * LE COUNT SERVONO A PER VEDERE QUALI TRA LE 3 REGIONI ABBIANO LA MASSIMA CONCENTRAZIONE DI TRALICCI
   * IN UN'AREA STRANDARDIZZATA PER OTTIMIZZARE L'ELABORAZIONE DEL CODICE MEGLIO FARLE DIRETTAMETE DA HIVE
   * RISPARMIANDO COSI' PIU' DI 1 MINUTO DI ELEBORAZIONE
   *

  val size3 = df_tralicci_TRENTINO_meteo_2020.count()
    println("Numero totale tralicci in microarea del TRENTINO: " + size3)
    println("Tralicci TRENTINO condizioni meteo del 2020: "); df_tralicci_TRENTINO_meteo_2020.show(50)

    val size2 = df_tralicci_FRIULI_meteo_2020.count()
    println("Numero totale tralicci in microarea del FRIULI: " + size2)
    println("Tralicci FRIULI condizioni meteo del 2020: "); df_tralicci_FRIULI_meteo_2020.show(50)

    val size1 = df_tralicci_VENETO_meteo_2020.count()
    println("Numero totale tralicci in microarea del VENETO: " + size1)
    println("Tralicci VENETO condizioni meteo del 2020: "); df_tralicci_VENETO_meteo_2020.show(50)

   */

  val time16 = LocalDateTime.now()
  val timeFinale = DateTimeFormatter.ofPattern("HH:mm:ss").format(time16)

  println("ALL JOBS DONE, TIME: " + timeFinale)

}

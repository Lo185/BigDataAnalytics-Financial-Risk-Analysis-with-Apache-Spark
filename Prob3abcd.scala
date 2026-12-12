import java.io.File
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import org.apache.spark.sql.SparkSession
import scala.math.Ordering.Implicits._

object Problem3 {
  // Define ordering for LocalDate (important for sorting)
  implicit val localDateOrdering: Ordering[LocalDate] = Ordering.by(_.toEpochDay)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("MyPortfolio")
      .getOrCreate()

    val sc = spark.sparkContext

    // === PART (a): read stocks ===
    val stockDir = args(0) + "/stocks"
    val stockFiles = Array("HistoricalData_MSFT.csv", "HistoricalData_NVDA.csv", "HistoricalData_TSLA.csv")

    val stocksRDD = sc.parallelize(stockFiles).flatMap { fileName =>
      val filePath = stockDir + "/" + fileName
      readCSV(new File(filePath)).map { case (date, price) => (fileName, date, price) }
    }

    println("Sample from stocks:")
    stocksRDD.take(5).foreach(println)

    // === PART (b): read factors ===
    val factorDir = args(0) + "/factors"
    val factorFiles = Array("S&P_500.csv", "Nasdaq_100.csv", "Dow_Jones.csv")

    val factorsRDD = sc.parallelize(factorFiles).flatMap { fileName =>
      val filePath = factorDir + "/" + fileName
      readCSV(new File(filePath))
    }

    println("Sample from factors:")
    factorsRDD.take(5).foreach(println)

    // === PART (c): compute VaR and CVaR for portfolio ===
    val alignedPrices = stocksRDD
      .map { case (_, date, price) => (date, price) }
      .groupBy(_._1)
      .mapValues(prices => prices.map(_._2).sum / prices.size) // average across stocks
      .sortBy(_._1)
      .map(_._2)
      .collect()

    val twoWeekReturns = alignedPrices.sliding(3).map { window =>
      if (window.length == 3) (window.last - window.head) / window.head else 0.0
    }.toArray.drop(1)

    val sortedReturns = twoWeekReturns.sorted
    val confidence = 0.05
    val index = (sortedReturns.length * confidence).toInt
    val VaR = sortedReturns(index)
    val CVaR = sortedReturns.take(index + 1).sum / (index + 1)

    println(f"Portfolio VaR (5%%): $VaR%.4f")
    println(f"Portfolio CVaR (5%%): $CVaR%.4f")

    // === PART (d): compute VaR and CVaR for each stock ===
    println("\nIndividual stock VaR and CVaR (5%):")

    stockFiles.foreach { fileName =>
      val stockData = stocksRDD
        .filter(_._1 == fileName)
        .map { case (_, date, price) => (date, price) }
        .sortBy(_._1)
        .map(_._2)
        .collect()

      val stockReturns = stockData.sliding(3).map { window =>
        if (window.length == 3) (window.last - window.head) / window.head else 0.0
      }.toArray.drop(1)

      val sortedStockReturns = stockReturns.sorted
      val index = (sortedStockReturns.length * confidence).toInt
      val VaR_stock = sortedStockReturns(index)
      val CVaR_stock = sortedStockReturns.take(index + 1).sum / (index + 1)

      println(f"$fileName -> VaR: $VaR_stock%.4f, CVaR: $CVaR_stock%.4f")
    }

    spark.stop()
  }

  // CSV parser function (same as before)
  def readCSV(file: File): Array[(LocalDate, Double)] = {
    // We handle both formats (stocks and factors)
    val formatter1 = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val formatter2 = DateTimeFormatter.ofPattern("MM/dd/yyyy")

    val lines = scala.io.Source.fromFile(file, "UTF-8").getLines().toArray
    val dataLines = lines.tail

    dataLines.flatMap { line =>
      try {
        val cols = line.split(',').map(_.trim)
        // Try both formats automatically
        val date =
          if (cols(0).contains("/")) LocalDate.parse(cols(0), formatter2)
          else LocalDate.parse(cols(0), formatter1)
        val adjClose = cols(5).replace("$", "").replace(",", "").toDouble
        Some((date, adjClose))
      } catch {
        case e: Exception =>
          println(s"Skipping bad line: $line")
          None
      }
    }
  }
}


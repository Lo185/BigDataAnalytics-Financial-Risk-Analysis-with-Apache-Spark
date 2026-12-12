import java.io.File
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import org.apache.spark.sql.SparkSession
import scala.util.Random
import scala.math.Ordering.Implicits._

object Prob3e {
  implicit val localDateOrdering: Ordering[LocalDate] = Ordering.by(_.toEpochDay)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("MyPortfolioPartE")
      .getOrCreate()
    val sc = spark.sparkContext

    // === Read stocks ===
    val stockDir = args(0) + "/stocks"
    val stockFiles = Array("HistoricalData_MSFT.csv", "HistoricalData_NVDA.csv", "HistoricalData_TSLA.csv")
    val stocksRDD = sc.parallelize(stockFiles).flatMap { fileName =>
      val filePath = stockDir + "/" + fileName
      readCSV(new File(filePath))
    }

    // === Read factors ===
    val factorDir = args(0) + "/factors"
    val factorFiles = Array("S&P_500.csv", "Nasdaq_100.csv", "Dow_Jones.csv")
    val factorsRDD = sc.parallelize(factorFiles).flatMap { fileName =>
      val filePath = factorDir + "/" + fileName
      readCSV(new File(filePath))
    }

    // === Aggregate portfolio ===
    val grouped = stocksRDD.groupBy(_._1).mapValues(list => list.map(_._2).sum).collect().toSeq
    val sortedPortfolio = grouped.sortBy(_._1)

    // Compute 10-day (2-week) returns
    val returns = sortedPortfolio.sliding(11).flatMap { window =>
      if (window.size == 11) {
        val ret = (window.last._2 - window.head._2) / window.head._2
        Some(ret)
      } else None
    }.toSeq

    // Historical portfolio VaR & CVaR (from previous part c)
    val historicalVaR = quantile(returns, 0.05)
    val historicalCVaR = returns.filter(_ <= historicalVaR).sum / returns.filter(_ <= historicalVaR).size

    println(f"Historical VaR (5%%): $historicalVaR%.4f")
    println(f"Historical CVaR (5%%): $historicalCVaR%.4f")

    // === Build independent factor distributions ===
    val factorReturns: Map[String, Seq[Double]] = factorFiles.map { file =>
      val filePath = factorDir + "/" + file
      val data = readCSV(new File(filePath)).sortBy(_._1)
      val returns = data.sliding(11).flatMap { window =>
        if (window.size == 11) {
          val ret = (window.last._2 - window.head._2) / window.head._2
          Some(ret)
        } else None
      }.toSeq
      (file, returns)
    }.toMap

    // === Simplified linear model coefficients ===
    // Assume arbitrary coefficients for illustration
    // In real Moodle script you should estimate these via linear regression
    val intercept = 0.0
    val betas = Map(
      "S&P_500.csv" -> 0.5,
      "Nasdaq_100.csv" -> 0.3,
      "Dow_Jones.csv" -> 0.2
    )

    // === Monte Carlo simulation under independence ===
    val simulations = 10000
    val mcReturns = (1 to simulations).map { _ =>
      val sampledFactors = betas.keys.map { factor =>
        val retList = factorReturns(factor)
        val sampled = retList(Random.nextInt(retList.size))
        betas(factor) * sampled
      }.sum + intercept
      sampledFactors
    }

    // Compute VaR and CVaR under independence assumption
    val mcVaR = quantile(mcReturns, 0.05)
    val mcCVaR = mcReturns.filter(_ <= mcVaR).sum / mcReturns.filter(_ <= mcVaR).size

    println(f"\n=== Results under independence assumption ===")
    println(f"Monte Carlo VaR (5%%): $mcVaR%.4f")
    println(f"Monte Carlo CVaR (5%%): $mcCVaR%.4f")

    spark.stop()
  }

  // CSV reader
  def readCSV(file: File): Array[(LocalDate, Double)] = {
    val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val lines = scala.io.Source.fromFile(file, "UTF-8").getLines().toArray
    val dataLines = lines.tail
    dataLines.flatMap { line =>
      try {
        val cols = line.split(',').map(_.trim)
        val date = LocalDate.parse(cols(0), formatter)
        val adjClose = cols(5).replace("$", "").toDouble
        Some((date, adjClose))
      } catch {
        case _: Exception => None
      }
    }
  }

  // Quantile function
  def quantile(data: Seq[Double], q: Double): Double = {
    val sorted = data.sorted
    val pos = (q * sorted.size).toInt
    sorted(math.min(pos, sorted.size - 1))
  }
}


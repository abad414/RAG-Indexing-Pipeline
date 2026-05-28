import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters.*
import org.apache.hadoop.io.{IntWritable, LongWritable, Text}
import org.apache.hadoop.mapreduce.{Mapper, Reducer, Job}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.hadoop.mapreduce.lib.input.{FileInputFormat, NLineInputFormat}
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat

// reads a file, tokenizes the words, and outputs (word, 1) for each word
class WordCountMapper extends Mapper[LongWritable, Text, Text, IntWritable] {
  private val one = new IntWritable(1)
  private val word = new Text()

  // FOR THE CLOUD
  //private var conf: Configuration = _

  // FOR THE CLOUD
  /*override def setup(context:Mapper[LongWritable, Text, Text, IntWritable]#Context): Unit = {
    conf = context.getConfiguration
  }*/

  override def map(key: LongWritable, value: Text, context: Mapper[LongWritable, Text, Text, IntWritable]#Context): Unit = {
    val filePath = value.toString
    try {
      // FOR LOCAL
      val pdfPath = Paths.get(filePath)
      // pdfs is defined in PDFReader.scala
      val text = Pdfs.readText(pdfPath)

      // FOR THE CLOUD
      //val text = Pdfs.readText(filePath, conf)

      // tokenization
      val tokens = text.toLowerCase.replaceAll("[^a-zA-Z\\s]", "").split("\\s+")
      
      // this is how it outputs (word, 1)
      tokens.filter(_.nonEmpty).foreach { token =>
        word.set(token)
        context.write(word, one)
      }
    } catch {
      case e: Exception =>
        println(s"Error: File is not a PDF, skipping: $filePath. ErrorMsg: ${e.getMessage}")
        word.set(s"ERROR_$filePath")
        context.write(word, one)
    }
  }
}

// receives mapper's outputs and sums them to get the total
class WordCountReducer extends Reducer[Text, IntWritable, Text, IntWritable] {
  override def reduce(key: Text, values: java.lang.Iterable[IntWritable], context: Reducer[Text, IntWritable, Text, IntWritable]#Context): Unit = {
    val sum = values.asScala.map(_.get).sum
    context.write(key, new IntWritable(sum))
  }
}

object WordCountJob {
  def main(args: Array[String]): Unit = {
    /*args.zipWithIndex.foreach { case (arg, i) =>
      println(s"args[$i]: $arg")
    }*/

    if (args.length < 3) {
      println("Error: Args is less than 3")
      //System.exit(1)
    }

    // FOR THE CLOUD
    /*val inputFile = args(1)
    val outputDir = args(2)*/

    // FOR LOCAL
    val inputFile = args(0)
    val outputDir = args(1)

    println(s"--- Starting WordCount Job ---")
    println(s"Input Directory: $inputFile")
    println(s"Output Directory: $outputDir")

    val conf = new Configuration()
    val job = Job.getInstance(conf, "Word Count")

    job.setJarByClass(this.getClass)
    job.setMapperClass(classOf[WordCountMapper])
    job.setReducerClass(classOf[WordCountReducer])

    job.setOutputKeyClass(classOf[Text])
    job.setOutputValueClass(classOf[IntWritable])

    job.setInputFormatClass(classOf[NLineInputFormat])
    NLineInputFormat.setNumLinesPerSplit(job, 1)

    FileInputFormat.addInputPath(job, new HadoopPath(inputFile))
    FileOutputFormat.setOutputPath(job, new HadoopPath(outputDir))

    System.exit(if (job.waitForCompletion(true)) 0 else 1)
  }
}


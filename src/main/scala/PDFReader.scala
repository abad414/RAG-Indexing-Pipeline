import org.apache.pdfbox.pdmodel.PDDocument
import org.apache.pdfbox.text.PDFTextStripper

import java.io.ByteArrayInputStream
import java.nio.file.{Files, Path, Paths}
import scala.collection.immutable.Vector
import sttp.client3.*
import sttp.client3.circe.*
import io.circe.*
import io.circe.generic.semiauto.*
import io.circe.parser.parse
import io.circe.Encoder
import org.apache.lucene.document.StoredField

import java.net.URI


/* Lucene imports */
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, StringField, TextField, KnnFloatVectorField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig, VectorSimilarityFunction}
import org.apache.lucene.store.FSDirectory

/* Map/Reduce imports */
import org.apache.hadoop.io.{IntWritable, LongWritable, Text}
import org.apache.hadoop.mapreduce.{Mapper, Reducer, Job}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.hadoop.mapreduce.lib.input.{FileInputFormat, NLineInputFormat}
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat

import scala.jdk.CollectionConverters.*

/*
* This reads the text in PDFs
* Code is based off of the pseudocode given from the HW description
* */
// FOR LOCAL TESTING
object Pdfs {
  def readText(p: Path): String = {
    val bytes = Files.readAllBytes(p)
    val doc = PDDocument.load(new ByteArrayInputStream(bytes))
    try PDFTextStripper().getText(doc) finally doc.close()
  }
}

// FOR THE CLOUD
/*object Pdfs:
  def readText(p: String, conf: Configuration): String = {
    val fs = FileSystem.get(URI.create(p), conf)
    val path = new HadoopPath(p)
    val stream = fs.open(path)
    try {
      val doc = PDDocument.load(stream)
      try PDFTextStripper().getText(doc) finally doc.close()
    } finally {
      stream.close()
    }
  }*/


/*
* This creates chunks of text
    Code is based off of the pseudocode given from the HW description
* */
object Chunker:
  def normalize(s: String): String = s.replaceAll("[^\\p{ASCII}]", " ").replaceAll("\\s+"," ").trim // Removes unnecessary characters
  def split(s: String, maxChars: Int = 1800, overlap: Int = 250): Vector[String] =
    val clean = normalize(s)
    val out = Vector.newBuilder[String]
    var i = 0
    while (i < clean.length) {
      val end = (i + maxChars).min(clean.length)
      val slice = clean.substring(i, end)
      val cut = slice.lastIndexWhere(ch => ch == '.' || ch == '\n')
      val piece = if cut >= (maxChars * 0.6).toInt then slice.substring(0, cut + 1) else slice
      out += piece
      i += (piece.length - overlap).max(1)
    }
    out.result()

/* Embed requests and response case classes based from the pseudocode given */
final case class EmbedReq(model: String, prompt: String)
object EmbedReq:
  given Encoder[EmbedReq] = deriveEncoder

final case class EmbedResp(embedding: Vector[Float])
object EmbedResp:
  given Decoder[EmbedResp] = deriveDecoder

/* This gets the embeddings from Ollama
* Again, code is based off of pseudocode given from HW description
* */
class Ollama(base: String = sys.env.getOrElse("OLLAMA_HOST", "http://127.0.0.1:11434")):
  private val backend = HttpClientSyncBackend()
  private val e_url = uri"$base/api/embeddings"

  def embed(texts: Vector[String], model: String): Vector[Array[Float]] = {
    texts.zipWithIndex.map { (text, idx) =>

      val requestBody = EmbedReq(model, text)
      val request = basicRequest
        .post(e_url)
        .body(requestBody)
        .response(asJson[EmbedResp])

      request.send(backend).body.fold(
        err => throw new RuntimeException(s"Failed to get embedding for chunk $idx: $err"),
        resp => resp.embedding.toArray
      )
    }
  }

class RagMapper extends Mapper[LongWritable, Text, IntWritable, Text] {
  private val client = new Ollama()
  
  // FOR THE CLOUD
  //private var conf: Configuration = _

  // encodes string to a JSON string
  private def encodeJsonString(s: String): String = {
    "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""
  }

  // will use later to normalize embeddings
  private def l2Normalize(v: Array[Float]): Array[Float] = {
    val norm = math.sqrt(v.map(x => x * x).sum).toFloat
    if (norm > 0) v.map(_ / norm) else v
  }
  
  // FOR THE CLOUD
  /*override def setup(context: Mapper[LongWritable, Text, IntWritable, Text]#Context): Unit = {
    conf = context.getConfiguration
  }*/

  override def map(key: LongWritable, value: Text, context: Mapper[LongWritable, Text, IntWritable, Text]#Context): Unit = {
    val pdfPathString = value.toString
    try {
      // FOR LOCAL TESTING
      val path = Paths.get(pdfPathString)
      val docId = path.getFileName.toString
      val text = Pdfs.readText(path)
      val chunks = Chunker.split(text)

      // FOR THE CLOUD
      /*val docId = Paths.get(URI.create(pdfPathString)).getFileName.toString
      val text = Pdfs.readText(pdfPathString, conf)
      val chunks = Chunker.split(text)*/

      // call ollama to get embeddings, normalize them
      val vecs = client.embed(chunks, "mxbai-embed-large").map(l2Normalize)

      val numReducers = context.getNumReduceTasks
      val shardId = (docId.hashCode & Int.MaxValue) % numReducers
      chunks.zip(vecs).zipWithIndex.foreach { case ((chunkText, embeddingVec), chunkId) =>
        val record = s"""{"doc_id":"$docId","chunk_id":$chunkId,"text":${encodeJsonString(chunkText)},"vec":[${embeddingVec.mkString(",")}]}"""
        context.write(new IntWritable(shardId), new Text(record))
      }
    } catch {
      case e: Exception =>
        println(s"ERROR in mapper for path '$pdfPathString': ${e.getMessage}")
        e.printStackTrace()
    }
  }
}

  class RagReducer extends Reducer[IntWritable, Text, Text, Text] {
    override def reduce(key: IntWritable, values: java.lang.Iterable[Text], context: Reducer[IntWritable, Text, Text, Text]#Context): Unit = {
      val shardId = key.get

      // create a temp directory
      val localIndexPath = Files.createTempDirectory(s"lucene-shard-$shardId-")
      val indexDir = FSDirectory.open(localIndexPath)

      val analyzer = new StandardAnalyzer()
      val config = new IndexWriterConfig(analyzer)
      val writer = new IndexWriter(indexDir, config)

      try {
        values.asScala.foreach { hadoopText =>
          // parse each value in values
          val jsonString = hadoopText.toString
          val parseResult = for {
            json <- parse(jsonString).left.map(_.toString)
            cursor = json.hcursor
            docId <- cursor.get[String]("doc_id").left.map(_.toString)
            chunkId <- cursor.get[Int]("chunk_id").left.map(_.toString)
            text <- cursor.get[String]("text").left.map(_.toString)
            vec <- cursor.get[Vector[Float]]("vec").left.map(_.toString)
          } yield {
            val doc = new Document()
            doc.add(new StringField("doc_id", docId, Field.Store.YES))
            doc.add(new StringField("chunk_id", chunkId.toString, Field.Store.YES))
            doc.add(new TextField("text", text, Field.Store.YES))
            doc.add(new KnnFloatVectorField("vec", vec.toArray, VectorSimilarityFunction.COSINE))

            // store the vector in a byte array for storage
            // do this to be able to do word analysis later
            val byteBuffer = java.nio.ByteBuffer.allocate(vec.length * 4)
            byteBuffer.asFloatBuffer().put(vec.toArray)
            doc.add(new StoredField("vec_stored", byteBuffer.array()))
            doc
          }
          parseResult match {
            case Right(doc) => writer.addDocument(doc)
            case Left(error) => println("Error")
          }
        }
      } finally {
        writer.commit()
        writer.close()
      }
      val conf = context.getConfiguration
      val fs = FileSystem.get(conf)
      val finalOutputPath = FileOutputFormat.getOutputPath(context)
      val hdfsShardPath = new HadoopPath(finalOutputPath, s"index_shard_$shardId")

      //println(s"Reducer for shard $shardId: Copying local index from $localIndexPath to final destination $hdfsShardPath")
      fs.copyFromLocalFile(new HadoopPath(localIndexPath.toString), hdfsShardPath)
    }
  }

object RagJob {
  def main(args: Array[String]): Unit = {
    args.zipWithIndex.foreach { case (arg, i) =>
      println(s"args[$i]: $arg")
    }

    if (args.length < 3) {
      println("Args is less than 3")
    }

    // FOR THE CLOUD
    //val inputPath = args(1)
    //val outputPath = args(2)

    // FOR LOCAL
    val inputPath = args(0)
    val outputPath = args(1)

    println(s"--- Starting Hadoop Job ---")
    println(s"Input Path: $inputPath")
    println(s"Output Path: $outputPath")

    val conf = new Configuration()
    val job = Job.getInstance(conf, "RAG Index Builder")

    job.setJarByClass(this.getClass)
    job.setMapperClass(classOf[RagMapper])
    job.setReducerClass(classOf[RagReducer])
    
    // FOR THE CLOUD
    //job.setNumReduceTasks(4)
    
    // FOR LOCAL
    job.setNumReduceTasks(1)

    job.setMapOutputKeyClass(classOf[IntWritable])
    job.setMapOutputValueClass(classOf[Text])

    job.setOutputKeyClass(classOf[Text])
    job.setOutputValueClass(classOf[Text])

    job.setInputFormatClass(classOf[NLineInputFormat])
    NLineInputFormat.setNumLinesPerSplit(job, 1)

    FileInputFormat.addInputPath(job, new HadoopPath(inputPath))
    FileOutputFormat.setOutputPath(job, new HadoopPath(outputPath))

    val success = job.waitForCompletion(true)
    System.exit(if (success) 0 else 1)
  }
}

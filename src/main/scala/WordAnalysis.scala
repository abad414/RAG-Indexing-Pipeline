import io.circe.generic.semiauto.{deriveDecoder, deriveEncoder}
import io.circe.{Decoder, Encoder}
import org.apache.lucene.index.{DirectoryReader, Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery, TopDocs}
import org.apache.lucene.store.FSDirectory
import sttp.client3.circe.asJson
import sttp.client3.{HttpClientSyncBackend, basicRequest}

import java.nio.file.Paths
import java.io.PrintWriter
import scala.collection.mutable.ArrayBuffer

object WordAnalysis {
  def cosineSimilarity(vec1: Array[Float], vec2: Array[Float]): Double = {
    val dotProduct = vec1.zip(vec2).map { case (a, b) => a * b }.sum
    val magnitude1 = math.sqrt(vec1.map(x => x * x).sum)
    val magnitude2 = math.sqrt(vec2.map(x => x * x).sum)
    if (magnitude1 == 0 || magnitude2 == 0) 0.0 else dotProduct / (magnitude1 * magnitude2)
  }

  def add(vec1: Array[Float], vec2: Array[Float]): Array[Float] = vec1.zip(vec2).map { case (a, b) => a + b }
  def subtract(vec1: Array[Float], vec2: Array[Float]): Array[Float] = vec1.zip(vec2).map { case (a, b) => a - b }

  // case class to hold the retrieved data for easier use
  case class IndexedChunk(docId: String, chunkId: Int, text: String, vector: Array[Float])

  def main(args: Array[String]): Unit = {
    if (args.length != 1) {
      println("Usage: AnalyzeEmbeddings <path_to_lucene_index_shard>")
      System.exit(1)
    }

    val indexPath = args(0)
    println(s"--- Analyzing embeddings in index: $indexPath ---")

    val directory = FSDirectory.open(Paths.get(indexPath))
    val reader = DirectoryReader.open(directory)
    val ollama = new Ollama()
    val writer = new PrintWriter("semantic_analysis_results.csv")

    try {
      writer.println("TestType,Item1,Item2,Item3,Result,Similarity")
      println("\n--- Loading all chunks and vectors from the Lucene index ---")
      val allChunks = new ArrayBuffer[IndexedChunk]()
      for (i <- 0 until reader.maxDoc()) {
        val doc = reader.storedFields().document(i)
        val byteBuffer = java.nio.ByteBuffer.wrap(doc.getBinaryValue("vec_stored").bytes)
        val floatBuffer = byteBuffer.asFloatBuffer()
        val vector = new Array[Float](floatBuffer.remaining())
        floatBuffer.get(vector)

        allChunks += IndexedChunk(
          docId = doc.get("doc_id"),
          chunkId = doc.get("chunk_id").toInt,
          text = doc.get("text"),
          vector = vector
        )
      }
      println(s"Successfully loaded ${allChunks.length} chunks from the index.")

      // Find semantically similar chunks
      if (allChunks.nonEmpty) {
        println("\n--- Testing Semantic Similarity of Chunks ---")
        writer.println("\nChunkSimilarity,SourceChunk,SimilarChunk,Similarity")
        
        val queryChunkIndex = math.min(10, allChunks.length - 1)
        val queryChunk = allChunks(queryChunkIndex)

        println(s"\nFinding chunks similar to (doc: ${queryChunk.docId}, chunk: ${queryChunk.chunkId}):")
        println(s"\"${queryChunk.text.take(150)}...\"")

        // calculate similarity
        val similarities = allChunks.zipWithIndex.map { case (otherChunk, idx) =>
          (idx, cosineSimilarity(queryChunk.vector, otherChunk.vector))
        }.toList

        // get the top 5 most similar chunks
        val top5Similar = similarities.sortBy(-_._2).filter(_._1 != queryChunkIndex).take(5)

        println("\nTop 5 most similar chunks found:")
        top5Similar.foreach { case (chunkIndex, similarity) =>
          val similarChunk = allChunks(chunkIndex)
          println(f"  Similarity: $similarity%.4f (doc: ${similarChunk.docId}, chunk: ${similarChunk.chunkId})")
          println(f"  Text: \"${similarChunk.text.take(150)}...\"")
          writer.println(s"ChunkSimilarity,${queryChunk.chunkId},${similarChunk.chunkId},$similarity")
        }
      }

      // word analogy and similarity that tests base model
      println("\n--- Testing Base Model with Word Similarity & Analogy ---")
      val wordPairs = List(("king", "queen"), ("software", "code"), ("king", "code")) // from HW description
      wordPairs.foreach { case (w1, w2) =>
        val vec1 = ollama.embed(Vector(w1), "mxbai-embed-large").head
        val vec2 = ollama.embed(Vector(w2), "mxbai-embed-large").head
        val similarity = cosineSimilarity(vec1, vec2)
        println(f"$w1 vs $w2 similarity: $similarity%.4f")
        writer.println(s"WordSimilarity,$w1,$w2,,,$similarity")
      }

      val kingVec = ollama.embed(Vector("king"), "mxbai-embed-large").head
      val manVec = ollama.embed(Vector("man"), "mxbai-embed-large").head
      val womanVec = ollama.embed(Vector("woman"), "mxbai-embed-large").head
      val queenVec = ollama.embed(Vector("queen"), "mxbai-embed-large").head
      val resultVec = add(subtract(kingVec, manVec), womanVec)
      val analogySimilarity = cosineSimilarity(resultVec, queenVec)
      println(f"Analogy result (king - man + woman) similarity to 'queen': $analogySimilarity%.4f")
      writer.println(s"WordAnalogy,king,man,woman,queen,$analogySimilarity")

    } finally {
      reader.close()
      directory.close()
      writer.close()
      println("\nResults written to semantic_analysis_results.csv")
    }
  }
}


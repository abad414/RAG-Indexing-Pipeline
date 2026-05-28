import org.scalatest.funsuite.AnyFunSuite

class tests extends AnyFunSuite {

  test("Chunker.normalize should trim whitespace from the beginning and end") {
    val inputText = "  hello world  "
    val expectedText = "hello world"
    val result = Chunker.normalize(inputText)
    assert(result == expectedText)
  }

  test("Chunker.normalize should replace multiple internal whitespaces with a single space") {
    val inputText = "this   has    extra   spaces"
    val expectedText = "this has extra spaces"
    val result = Chunker.normalize(inputText)
    assert(result == expectedText)
  }

  test("Chunker.split should break text into chunks with the correct overlap") {
    val text = "012345678901234567890123456789" // 30 chars
    val chunks = Chunker.split(text, maxChars = 10, overlap = 3)

    assert(chunks.length == 7)
    assert(chunks(0) == "0123456789")
    assert(chunks(1) == "7890123456") // Verifies overlap logic
  }

  test("Chunker.split should handle text shorter than one chunk") {
    val text = "short text"
    val chunks = Chunker.split(text, maxChars = 100, overlap = 10)
    assert(chunks.length == 10)
    assert(chunks.head == "short text")
    assert(chunks(1) == "hort text")
  }

  test("Chunker.split should return an empty vector for an empty string") {
    val text = ""
    val chunks = Chunker.split(text)
    assert(chunks.isEmpty)
  }
}


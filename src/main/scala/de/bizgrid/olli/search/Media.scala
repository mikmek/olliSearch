package de.bizgrid.olli.search

import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, Path, StandardCopyOption}
import java.util.concurrent.TimeUnit
import org.apache.pdfbox.Loader
import org.apache.pdfbox.text.PDFTextStripper

/** Explicit descriptor on a Media-Entity, not a guessed relationship to a business entity.
  * data.media = {id, contentType, sha256, scanStatus}; id must be the Media-Entity ID.
  * Bytes are fetched only from the configured Store, with content-hash validation.
  */
final class Media(base: String, token: String, cache: Path, web: Web) {
  Files.createDirectories(cache)
  def locations(state: State): Vector[Location] = Media.descriptor(state).fold(Vector.empty[Location]) { m =>
    require(m("id").str == state.id.toString, "Media identity must equal the Media-Entity ID")
    val status = Media.status(m)
    // Never use cached content of an invalid/quarantined medium.
    if (!Media.Cleared(status)) Vector.empty
    else {
      val format = m("contentType").str.toLowerCase.takeWhile(_ != ';').trim
      if (!Media.Formats(format)) Vector.empty
      else {
        val hash = m("sha256").str.toLowerCase
        require(hash.matches("[a-f0-9]{64}"), "A verified content hash is required")
        val key = Hash.text(s"extract-v1:${state.tenant}:${state.id}:$hash:$format")
        val saved = cache.resolve(s"$key.json")
        val pages = if (Files.exists(saved)) ujson.read(Files.readString(saved)) else {
          val headers = if (token.isEmpty) Map.empty[String, String] else Map("Authorization" -> s"Bearer $token")
          val bytes = web.bytes(s"$base/api/media/${state.id}/content", headers = headers, limit = 20 * 1024 * 1024)
          require(Hash.bytes(bytes) == hash, "Media content changed; refusing stale locator")
          val value = if (format == "application/pdf") PdfWorker.extract(bytes) else {
            val decoder = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
            ujson.Arr(ujson.Obj("text" -> decoder.decode(java.nio.ByteBuffer.wrap(bytes)).toString,
              "locator" -> ujson.Obj("type" -> "textSegment", "segment" -> 1)))
          }
          val temp = Files.createTempFile(cache, "extract-", ".tmp")
          try {
            Files.writeString(temp, ujson.write(value))
            Files.move(temp, saved, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
          } finally Files.deleteIfExists(temp)
          value
        }
        pages.arr.toVector.map { page =>
          Location(page("text").str, ujson.Obj("kind" -> "mediaContent", "mediaId" -> state.id.toString,
            "extractionRef" -> key, "contentHash" -> hash, "locator" -> page("locator"),
            "precision" -> (if (format == "application/pdf") "sourceStructure" else "extractedText")),
            partial = page.obj.get("partial").exists(_.bool))
        }
      }
    }
  }
}

object Media {
  val Formats = Set("text/plain", "text/markdown", "application/pdf")
  val Cleared = Set("cleared", "available") // MediaRegistry uses status=available after ScanCleared.
  def status(m: ujson.Value): String = m.obj.get("scanStatus").orElse(m.obj.get("status")).fold("pending")(_.str)
  def descriptor(state: State): Option[ujson.Value] = state.data.objOpt.flatMap { data =>
    data.get("media").orElse(if (Set("id", "mediaKind", "sha256", "contentType").subsetOf(data.keySet.toSet)) Some(state.data) else None)
  }
}

object PdfWorker {
  private def classPath: String = {
    val loaded = Iterator.iterate(getClass.getClassLoader)(_.getParent).takeWhile(_ != null).flatMap {
      case loader: java.net.URLClassLoader => loader.getURLs.toVector.filter(_.getProtocol == "file").map(url => Path.of(url.toURI).toString)
      case _ => Vector.empty
    }.toVector
    (loaded ++ System.getProperty("java.class.path").split(java.io.File.pathSeparator).toVector).distinct.mkString(java.io.File.pathSeparator)
  }
  /** Parsing is isolated from the API/consumer heap and forcibly terminated after 30s. */
  def extract(bytes: Array[Byte]): ujson.Value = {
    val input = Files.createTempFile("olli-pdf-", ".pdf")
    val output = Files.createTempFile("olli-text-", ".json")
    val errors = Files.createTempFile("olli-extract-", ".log")
    try {
      Files.write(input, bytes)
      val java = Path.of(System.getProperty("java.home"), "bin", if (System.getProperty("os.name").startsWith("Windows")) "java.exe" else "java").toString
      val process = new ProcessBuilder(java, "-Xmx256m", "-Dpdfbox.fontcache=" + System.getProperty("java.io.tmpdir"),
        "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"), "-cp", classPath,
        "de.bizgrid.olli.search.ExtractMain", input.toString, output.toString).redirectError(errors.toFile).redirectOutput(ProcessBuilder.Redirect.DISCARD).start()
      if (!process.waitFor(30, TimeUnit.SECONDS)) {
        process.destroyForcibly().waitFor()
        throw new IllegalStateException("PDF extraction timed out")
      }
      require(process.exitValue() == 0, "PDF extraction failed (encrypted, damaged or resource limit)")
      require(Files.size(output) <= 8 * 1024 * 1024, "Extracted text too large")
      ujson.read(Files.readString(output))
    } finally {
      Files.deleteIfExists(input); Files.deleteIfExists(output); Files.deleteIfExists(errors)
    }
  }
}

object ExtractMain {
  def main(args: Array[String]): Unit = {
    require(args.length == 2)
    val document = Loader.loadPDF(Path.of(args(0)).toFile)
    try {
      require(!document.isEncrypted && document.getNumberOfPages <= 1000, "Unsupported PDF")
      val result = ujson.Arr()
      var budget = Projector.MaxCharacters
      (1 to document.getNumberOfPages).iterator.takeWhile(_ => budget > 0).take(Projector.MaxLocations).foreach { page =>
        val stripper = new PDFTextStripper()
        stripper.setStartPage(page); stripper.setEndPage(page)
        val full = stripper.getText(document)
        val text = full.take(budget)
        budget -= text.length
        val partial = full.length > text.length || ((budget == 0 || page == Projector.MaxLocations) && page < document.getNumberOfPages)
        result.value += ujson.Obj("text" -> text, "locator" -> ujson.Obj("type" -> "pdfPage", "page" -> page), "partial" -> partial)
      }
      Files.writeString(Path.of(args(1)), ujson.write(result))
    } finally document.close()
  }
}

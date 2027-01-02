package org.apache.hadoop.io.compress;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import com.aayushatharva.brotli4j.Brotli4jLoader;
import com.aayushatharva.brotli4j.decoder.BrotliInputStream;
import com.aayushatharva.brotli4j.encoder.BrotliOutputStream;
import com.aayushatharva.brotli4j.encoder.Encoder;

import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;

/**
 * Hadoop compression codec adapter for Brotli.
 *
 * This class exists because Parquet 1.13.1 resolves BROTLI through
 * "org.apache.hadoop.io.compress.BrotliCodec" and Hadoop instantiates that
 * class by reflection. The former brotli-codec/JBrotli dependency worked on
 * some platforms but could not load a Windows DLL and is no longer maintained
 * in a way suitable for this connector.
 *
 * Brotli4j provides maintained native binaries for Windows and Linux. This
 * adapter keeps that implementation behind Hadoop's standard CompressionCodec
 * API, so the existing Parquet writer and reader code does not need changes.
 */
public class BrotliCodec implements Configurable, CompressionCodec {

	static {
		// Fail early if Brotli4j cannot find or load the native library.
		Brotli4jLoader.ensureAvailability();
	}

	private Configuration conf;

	@Override
	public void setConf(Configuration conf) {
		this.conf = conf;
	}

	@Override
	public Configuration getConf() {
		return conf;
	}

	@Override
	public CompressionOutputStream createOutputStream(OutputStream out) throws IOException {
		return createOutputStream(out, createCompressor());
	}

	@Override
	public CompressionOutputStream createOutputStream(OutputStream out, Compressor compressor) throws IOException {
		// Parquet pages use the same codec stream across all rows.
		int quality = conf != null ? conf.getInt("parquet.brotli.compression.level", 4) : 4;
		Encoder.Parameters parameters = new Encoder.Parameters().setQuality(quality);
		return new HadoopBrotliOutputStream(out, parameters);
	}

	@Override
	public CompressionInputStream createInputStream(InputStream in) throws IOException {
		return createInputStream(in, createDecompressor());
	}

	@Override
	public CompressionInputStream createInputStream(InputStream in, Decompressor decompressor) throws IOException {
		return new HadoopBrotliInputStream(in);
	}

	@Override
	public Class<? extends Compressor> getCompressorType() {
		// CodecPool only needs one implementation type for stream pooling.
		return DummyCompressor.class;
	}

	@Override
	public Compressor createCompressor() {
		return new DummyCompressor();
	}

	@Override
	public Class<? extends Decompressor> getDecompressorType() {
		// CodecPool only needs one implementation type for stream pooling.
		return DummyDecompressor.class;
	}

	@Override
	public Decompressor createDecompressor() {
		return new DummyDecompressor();
	}

	@Override
	public String getDefaultExtension() {
		return ".br";
	}

	private static class HadoopBrotliOutputStream extends CompressionOutputStream {
		private final BrotliOutputStream brotliOut;

		HadoopBrotliOutputStream(OutputStream out, Encoder.Parameters parameters) throws IOException {
			super(out);
			// The underlying stream owns the native Brotli encoder.
			this.brotliOut = new BrotliOutputStream(out, parameters);
		}

		@Override
		public void write(int b) throws IOException {
			brotliOut.write(b);
		}

		@Override
		public void write(byte[] b, int off, int len) throws IOException {
			brotliOut.write(b, off, len);
		}

		@Override
		public void finish() throws IOException {
			// Flush the native encoder and write the remaining Brotli bytes.
			brotliOut.flush();
		}

		@Override
		public void resetState() throws IOException {
			// Brotli4j creates a complete stream; it cannot be reset in place.
			throw new IOException("Brotli stream reset is not supported");
		}

		@Override
		public void close() throws IOException {
			brotliOut.close();
		}
	}

	private static class HadoopBrotliInputStream extends CompressionInputStream {
		private final BrotliInputStream brotliIn;

		HadoopBrotliInputStream(InputStream in) throws IOException {
			super(in);
			// The underlying stream owns the native Brotli decoder.
			this.brotliIn = new BrotliInputStream(in);
		}

		@Override
		public int read() throws IOException {
			return brotliIn.read();
		}

		@Override
		public int read(byte[] b, int off, int len) throws IOException {
			return brotliIn.read(b, off, len);
		}

		@Override
		public void resetState() throws IOException {
			// Reuse the Hadoop decompressor wrapper, not decoder state.
			throw new IOException("Brotli stream reset is not supported");
		}

		@Override
		public void close() throws IOException {
			brotliIn.close();
		}
	}

	public static class DummyCompressor implements Compressor {
		// Compression is delegated to HadoopBrotliOutputStream, not this interface.
		@Override
		public void setInput(byte[] b, int off, int len) {
		}

		@Override
		public boolean needsInput() {
			return true;
		}

		@Override
		public void setDictionary(byte[] b, int off, int len) {
		}

		@Override
		public long getBytesRead() {
			return 0;
		}

		@Override
		public long getBytesWritten() {
			return 0;
		}

		@Override
		public void finish() {
		}

		@Override
		public boolean finished() {
			return true;
		}

		@Override
		public int compress(byte[] b, int off, int len) {
			return 0;
		}

		@Override
		public void reset() {
		}

		@Override
		public void end() {
		}

		@Override
		public void reinit(Configuration conf) {
		}
	}

	public static class DummyDecompressor implements Decompressor {
		// Decompression is delegated to HadoopBrotliInputStream, not this interface.
		@Override
		public void setInput(byte[] b, int off, int len) {
		}

		@Override
		public boolean needsInput() {
			return true;
		}

		@Override
		public void setDictionary(byte[] b, int off, int len) {
		}

		@Override
		public boolean needsDictionary() {
			return false;
		}

		@Override
		public boolean finished() {
			return true;
		}

		@Override
		public int decompress(byte[] b, int off, int len) throws IOException {
			return 0;
		}

		@Override
		public int getRemaining() {
			return 0;
		}

		@Override
		public void reset() {
		}

		@Override
		public void end() {
		}
	}
}

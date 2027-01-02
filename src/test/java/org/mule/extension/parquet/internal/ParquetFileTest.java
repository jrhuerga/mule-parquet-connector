package org.mule.extension.parquet.internal;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mule.extension.parquet.internal.io.OutputFile.nioPathToOutputFile;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.PositionOutputStream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

public class ParquetFileTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void createRejectsExistingFileAndOverwriteReplacesIt() throws IOException {
        Path path = temporaryFolder.getRoot().toPath().resolve("output.parquet");
        org.apache.parquet.io.OutputFile output = nioPathToOutputFile(path);
        try (PositionOutputStream stream = output.create(0)) {
            stream.write(new byte[] {1, 2, 3});
            assertEquals(3, stream.getPos());
        }

        assertThrows(FileAlreadyExistsException.class, () -> output.create(0));
        assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(path));

        try (PositionOutputStream stream = output.createOrOverwrite(0)) {
            stream.write(4);
            assertEquals(1, stream.getPos());
        }
        assertArrayEquals(new byte[] {4}, Files.readAllBytes(path));
    }

    @Test
    public void fileOperationRoundTripsAndRejectsExistingOutput() throws IOException {
        byte[] avro = employeeAvro();
        Path path = temporaryFolder.getRoot().toPath().resolve("employee.parquet");
        ParquetOperations operations = new ParquetOperations();
        operations.writeAvroToParquet(new ByteArrayInputStream(avro), path.toString(),
                CompressionCodecName.SNAPPY);
        byte[] original = Files.readAllBytes(path);
        JsonArray employees = JsonParser.parseString(operations.readParquet(path.toString())).getAsJsonArray();
        assertEquals(5000, employees.size());
        JsonObject employee = employees.get(0).getAsJsonObject();
        assertEquals("Ana", employee.get("name").getAsString());
        assertEquals("1970-01-01", employee.get("birthDate").getAsString());
        assertEquals(2, employee.getAsJsonArray("vacations").get(0).getAsJsonObject().get("daysTaken").getAsInt());
        assertThrows(FileAlreadyExistsException.class,
                () -> operations.writeAvroToParquet(new ByteArrayInputStream(avro), path.toString(),
                        CompressionCodecName.SNAPPY));
        assertArrayEquals(original, Files.readAllBytes(path));

        original[4] = (byte) 0xff;
        Files.write(path, original);
        assertThrows(IOException.class, () -> operations.readParquet(path.toString()));
        Files.delete(path);
    }

    @Test
    public void streamOperationRoundTripsLogicalDate() throws IOException {
        ParquetOperations operations = new ParquetOperations();
        try (InputStream parquet = operations.writeAvroToParquetStream(
                new ByteArrayInputStream(employeeAvro()), CompressionCodecName.SNAPPY)) {
            JsonArray employees = JsonParser.parseString(operations.readParquetStream(parquet)).getAsJsonArray();
            assertEquals(5000, employees.size());
            JsonObject employee = employees.get(0).getAsJsonObject();
            assertEquals("Ana", employee.get("name").getAsString());
            assertEquals("1970-01-01", employee.get("birthDate").getAsString());
            assertEquals(2, employee.getAsJsonArray("vacations").get(0).getAsJsonObject().get("daysTaken").getAsInt());
        }
    }

    @Test
    public void streamOperationRoundTripsWithBrotli() throws IOException {
        ParquetOperations operations = new ParquetOperations();
        try (InputStream parquet = operations.writeAvroToParquetStream(
                new ByteArrayInputStream(employeeAvro()), CompressionCodecName.BROTLI)) {
            JsonArray employees = JsonParser.parseString(operations.readParquetStream(parquet)).getAsJsonArray();
            assertEquals(5000, employees.size());
            JsonObject employee = employees.get(0).getAsJsonObject();
            assertEquals("Ana", employee.get("name").getAsString());
            assertEquals("1970-01-01", employee.get("birthDate").getAsString());
            assertEquals(2, employee.getAsJsonArray("vacations").get(0).getAsJsonObject().get("daysTaken").getAsInt());
        }
    }

    private byte[] employeeAvro() throws IOException {
        Schema schema = new Schema.Parser().parse("{\"type\":\"record\",\"name\":\"Employee\",\"fields\":["
                + "{\"name\":\"name\",\"type\":\"string\"},"
                + "{\"name\":\"birthDate\",\"type\":{\"type\":\"int\",\"logicalType\":\"date\"}},"
                + "{\"name\":\"vacations\",\"type\":{\"type\":\"array\",\"items\":"
                + "{\"type\":\"record\",\"name\":\"Vacation\",\"fields\":["
                + "{\"name\":\"startDate\",\"type\":{\"type\":\"int\",\"logicalType\":\"date\"}},"
                + "{\"name\":\"daysTaken\",\"type\":\"int\"}]}}}]}");
        GenericRecord record = new GenericData.Record(schema);
        record.put("name", "Ana");
        record.put("birthDate", 0);
        GenericRecord vacation = new GenericData.Record(schema.getField("vacations").schema().getElementType());
        vacation.put("startDate", 1);
        vacation.put("daysTaken", 2);
        record.put("vacations", Collections.singletonList(vacation));
        ByteArrayOutputStream avro = new ByteArrayOutputStream();
        try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            writer.create(schema, avro);
            for (int i = 0; i < 5000; i++) {
                writer.append(record);
            }
        }
        return avro.toByteArray();
    }
}


package com.example.source;

import com.example.model.LineItem;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDate;

public class LineItemFileSource extends RichSourceFunction<LineItem> {

    private final String path;
    private final long maxRecords;

    private volatile boolean running = true;

    public LineItemFileSource(String path) {
        this(path, Long.MAX_VALUE);
    }

    public LineItemFileSource(String path, long maxRecords) {
        if (maxRecords <= 0) {
            throw new IllegalArgumentException(
                    "maxRecords must be positive");
        }

        this.path = path;
        this.maxRecords = maxRecords;
    }

    @Override
    public void run(SourceContext<LineItem> ctx) throws Exception {

        long count = 0;
        long lineNumber = 0;

        try (BufferedReader reader = Files.newBufferedReader(
                Paths.get(path), StandardCharsets.UTF_8)) {

            String line;

            while (running
                    && count < maxRecords
                    && (line = reader.readLine()) != null) {

                lineNumber++;

                if (line.trim().isEmpty()) {
                    continue;
                }

                String[] fields = line.split("\\|", -1);

                if (fields.length < 16) {
                    throw new IllegalArgumentException(
                            "Invalid LINEITEM record at line "
                                    + lineNumber + ": " + line);
                }

                String shipDate = fields[10].trim();

                // 检查日期格式
                LocalDate.parse(shipDate);

                LineItem lineItem = new LineItem(
                        Long.parseLong(fields[0].trim()),
                        Double.parseDouble(fields[5].trim()),
                        Double.parseDouble(fields[6].trim()),
                        shipDate
                );

                synchronized (ctx.getCheckpointLock()) {
                    if (running) {
                        ctx.collect(lineItem);
                    }
                }

                count++;
            }
        }

        System.out.println(
                "[LINEITEM SOURCE] Finished. Records = " + count
                        + ", MaxRecords = " + maxRecords);
    }

    @Override
    public void cancel() {
        running = false;
    }
}

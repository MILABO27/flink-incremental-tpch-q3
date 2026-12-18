
package com.example.source;

import com.example.model.Order;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDate;

public class OrderFileSource extends RichSourceFunction<Order> {

    private final String path;
    private final long maxRecords;

    private volatile boolean running = true;

    public OrderFileSource(String path) {
        this(path, Long.MAX_VALUE);
    }

    public OrderFileSource(String path, long maxRecords) {
        if (maxRecords <= 0) {
            throw new IllegalArgumentException(
                    "maxRecords must be positive");
        }

        this.path = path;
        this.maxRecords = maxRecords;
    }

    @Override
    public void run(SourceContext<Order> ctx) throws Exception {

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

                if (fields.length < 9) {
                    throw new IllegalArgumentException(
                            "Invalid ORDERS record at line "
                                    + lineNumber + ": " + line);
                }

                String orderDate = fields[4].trim();

                // 检查日期格式
                LocalDate.parse(orderDate);

                Order order = new Order(
                        Long.parseLong(fields[0].trim()),
                        Long.parseLong(fields[1].trim()),
                        orderDate,
                        Integer.parseInt(fields[7].trim())
                );

                synchronized (ctx.getCheckpointLock()) {
                    if (running) {
                        ctx.collect(order);
                    }
                }

                count++;
            }
        }

        System.out.println(
                "[ORDERS SOURCE] Finished. Records = " + count
                        + ", MaxRecords = " + maxRecords);
    }

    @Override
    public void cancel() {
        running = false;
    }
}

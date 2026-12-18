
package com.example.source;

import com.example.model.Customer;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;

public class CustomerFileSource extends RichSourceFunction<Customer> {

    private final String path;
    private final long maxRecords;

    private volatile boolean running = true;

    public CustomerFileSource(String path) {
        this(path, Long.MAX_VALUE);
    }

    public CustomerFileSource(String path, long maxRecords) {
        if (maxRecords <= 0) {
            throw new IllegalArgumentException(
                    "maxRecords must be positive");
        }

        this.path = path;
        this.maxRecords = maxRecords;
    }

    @Override
    public void run(SourceContext<Customer> ctx) throws Exception {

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

                if (fields.length < 8) {
                    throw new IllegalArgumentException(
                            "Invalid CUSTOMER record at line "
                                    + lineNumber + ": " + line);
                }

                Customer customer = new Customer(
                        Long.parseLong(fields[0].trim()),
                        fields[1].trim(),
                        fields[6].trim()
                );

                synchronized (ctx.getCheckpointLock()) {
                    if (running) {
                        ctx.collect(customer);
                    }
                }

                count++;
            }
        }

        System.out.println(
                "[CUSTOMER SOURCE] Finished. Records = " + count
                        + ", MaxRecords = " + maxRecords);
    }

    @Override
    public void cancel() {
        running = false;
    }
}


package com.example;

import com.example.model.Q3Result;

import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.configuration.Configuration;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Experiment 5:
 * Parallelism Scalability Evaluation for TPC-H Q3.
 *
 * Source parallelism: 1
 * Join operator parallelism: configurable
 * Sink parallelism: 1
 */
public class FlinkQ3Parallelism {

    // SF1.0 dataset paths
    private static final String DEFAULT_CUSTOMER_PATH =
            "../data/sf1.0/customer.tbl";

    private static final String DEFAULT_ORDER_PATH =
            "../data/sf1.0/orders.tbl";

    private static final String DEFAULT_LINEITEM_PATH =
            "../data/sf1.0/lineitem.tbl";

    private static final String DEFAULT_OUTPUT_ROOT =
            "../validation/sf1.0/parallelism";

    // TPC-H SF1.0 record counts
    private static final long DEFAULT_CUSTOMERS = 150_000L;
    private static final long DEFAULT_ORDERS = 1_500_000L;
    private static final long DEFAULT_LINEITEMS = 6_001_215L;

    private static final int DEFAULT_BATCHES = 10;
    private static final int TOP_K = 10;

    public static void main(String[] args) throws Exception {

        // --------------------------------------------------
        // 1. Read configuration
        // --------------------------------------------------

        int parallelism = args.length > 0
                ? Integer.parseInt(args[0]) : 1;

        String customerPath = args.length > 1
                ? args[1] : DEFAULT_CUSTOMER_PATH;

        String orderPath = args.length > 2
                ? args[2] : DEFAULT_ORDER_PATH;

        String lineItemPath = args.length > 3
                ? args[3] : DEFAULT_LINEITEM_PATH;

        String outputRoot = args.length > 4
                ? args[4] : DEFAULT_OUTPUT_ROOT;

        long customerCount = args.length > 5
                ? Long.parseLong(args[5]) : DEFAULT_CUSTOMERS;

        long orderCount = args.length > 6
                ? Long.parseLong(args[6]) : DEFAULT_ORDERS;

        long lineItemCount = args.length > 7
                ? Long.parseLong(args[7]) : DEFAULT_LINEITEMS;

        int batchCount = args.length > 8
                ? Integer.parseInt(args[8]) : DEFAULT_BATCHES;

        String runId = args.length > 9
                ? args[9] : "1";

        if (parallelism < 1 || batchCount < 1) {
            throw new IllegalArgumentException(
                    "Parallelism and batch count must be positive."
            );
        }

        // --------------------------------------------------
        // 2. Build batch configuration
        // --------------------------------------------------

        FlinkQ3Incremental.BatchConfig[] batches =
                createBatches(
                        customerCount,
                        orderCount,
                        lineItemCount,
                        batchCount
                );

        System.out.println("========================================");
        System.out.println("TPC-H Q3 Parallelism Experiment");
        System.out.println("========================================");

        System.out.println("Dataset: SF1.0");
        System.out.println("Parallelism: " + parallelism);
        System.out.println("Customers: " + customerCount);
        System.out.println("Orders: " + orderCount);
        System.out.println("LineItems: " + lineItemCount);
        System.out.println("Batches: " + batchCount);
        System.out.println("Run ID: " + runId);

        // --------------------------------------------------
        // 3. Create Flink execution environment
        // --------------------------------------------------

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // Default parallelism = 1.
        // Individual Join operators override this setting.
        env.setParallelism(1);

        // --------------------------------------------------
        // 4. Source
        // --------------------------------------------------

        DataStream<FlinkQ3Incremental.Event> events =
                env.addSource(
                                new FlinkQ3Incremental.IncrementalBatchSource(
                                        customerPath,
                                        orderPath,
                                        lineItemPath,
                                        batches
                                )
                        )
                        .name("SF1.0 Incremental Batch Source")
                        .setParallelism(1);

        // --------------------------------------------------
        // 5. Customer-Order Join
        // --------------------------------------------------

        DataStream<FlinkQ3Incremental.Event> customerOrderEvents =
                events
                        .keyBy(event -> event.key)
                        .process(
                                new FlinkQ3Incremental
                                        .IncrementalCustomerOrderJoin()
                        )
                        .name("Customer-Order Join")
                        .setParallelism(parallelism);

        // --------------------------------------------------
        // 6. Order-LineItem Join
        // --------------------------------------------------

        DataStream<FlinkQ3Incremental.Event> resultEvents =
                customerOrderEvents
                        .keyBy(event -> event.key)
                        .process(
                                new FlinkQ3Incremental
                                        .IncrementalOrderLineItemJoin()
                        )
                        .name("Order-LineItem Join")
                        .setParallelism(parallelism);

        // --------------------------------------------------
        // 7. Result Sink
        // --------------------------------------------------

        resultEvents
                .addSink(
                        new ParallelismResultSink(
                                outputRoot,
                                parallelism,
                                runId
                        )
                )
                .name("Parallelism Result Sink")
                .setParallelism(1);

        // --------------------------------------------------
        // 8. Execute and measure total job execution time
        // --------------------------------------------------

        long startTime = System.nanoTime();

        env.execute(
                "TPC-H Q3 - Parallelism " + parallelism
        );

        long endTime = System.nanoTime();

        double executionTimeMs =
                (endTime - startTime) / 1_000_000.0;

        System.out.printf(
                Locale.ROOT,
                "%n[RESULT] Parallelism = %d, Execution Time = %.3f ms%n",
                parallelism,
                executionTimeMs
        );

        // --------------------------------------------------
        // 9. Append performance result
        // --------------------------------------------------

        writePerformanceResult(
                outputRoot,
                parallelism,
                runId,
                executionTimeMs
        );

        System.out.println("Experiment completed.");
    }

    // ======================================================
    // Divide the input dataset into batches
    // ======================================================

    private static FlinkQ3Incremental.BatchConfig[] createBatches(
            long customers,
            long orders,
            long lineItems,
            int batchCount) {

        FlinkQ3Incremental.BatchConfig[] batches =
                new FlinkQ3Incremental.BatchConfig[batchCount];

        for (int i = 0; i < batchCount; i++) {

            batches[i] =
                    new FlinkQ3Incremental.BatchConfig(
                            i + 1,
                            splitCount(customers, batchCount, i),
                            splitCount(orders, batchCount, i),
                            splitCount(lineItems, batchCount, i)
                    );
        }

        return batches;
    }

    private static long splitCount(
            long total,
            int batchCount,
            int index) {

        long base = total / batchCount;
        long remainder = total % batchCount;

        return base + (index < remainder ? 1 : 0);
    }

    // ======================================================
    // Performance result writer
    // ======================================================

    private static void writePerformanceResult(
            String outputRoot,
            int parallelism,
            String runId,
            double executionTimeMs) throws Exception {

        Path directory = Paths.get(outputRoot);
        Files.createDirectories(directory);

        Path csv = directory.resolve(
                "parallelism_performance.csv"
        );

        boolean writeHeader =
                !Files.exists(csv) || Files.size(csv) == 0;

        try (BufferedWriter writer = Files.newBufferedWriter(
                csv,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND)) {

            if (writeHeader) {
                writer.write(
                        "RunID,Parallelism,ExecutionTimeMs"
                );
                writer.newLine();
            }

            writer.write(String.format(
                    Locale.ROOT,
                    "%s,%d,%.3f",
                    runId,
                    parallelism,
                    executionTimeMs
            ));

            writer.newLine();
        }
    }

    // ======================================================
    // Single-parallelism result sink
    // ======================================================

    public static class ParallelismResultSink
            extends RichSinkFunction<FlinkQ3Incremental.Event> {

        private final String outputRoot;
        private final int parallelism;
        private final String runId;

        private transient Map<Long, Q3Result> latestResults;

        private long resultUpdateCount = 0;

        public ParallelismResultSink(
                String outputRoot,
                int parallelism,
                String runId) {

            this.outputRoot = outputRoot;
            this.parallelism = parallelism;
            this.runId = runId;
        }

        @Override
        public void open(Configuration parameters) throws Exception {

            super.open(parameters);

            latestResults = new HashMap<>();
        }

        @Override
        public void invoke(
                FlinkQ3Incremental.Event event,
                Context context) {

            // Only collect actual Q3 result updates.
            // START and END markers are intentionally ignored.

            if ("RESULT".equals(event.type)) {

                latestResults.put(
                        event.result.orderKey,
                        event.result
                );

                resultUpdateCount++;
            }
        }

        @Override
        public void close() throws Exception {

            try {

                List<Q3Result> results =
                        new ArrayList<>(latestResults.values());

                // Sort by revenue descending.
                // Use the same tie-breaking rules as the
                // original incremental result sink.

                results.sort(
                        Comparator.comparingDouble(
                                        (Q3Result r) -> r.revenue
                                ).reversed()
                                .thenComparing(r -> r.orderDate)
                                .thenComparingLong(r -> r.orderKey)
                );

                int count = Math.min(TOP_K, results.size());

                Path directory = Paths.get(outputRoot);
                Files.createDirectories(directory);

                String filename = String.format(
                        Locale.ROOT,
                        "parallelism_p%d_run%s_top10.csv",
                        parallelism,
                        runId
                );

                Path output = directory.resolve(filename);

                try (BufferedWriter writer = Files.newBufferedWriter(
                        output,
                        StandardCharsets.UTF_8)) {

                    writer.write(
                            "orderKey,orderDate,shipPriority,revenue"
                    );

                    writer.newLine();

                    for (int i = 0; i < count; i++) {

                        Q3Result r = results.get(i);

                        writer.write(
                                r.orderKey + "," +
                                        r.orderDate + "," +
                                        r.shipPriority + "," +
                                        r.revenue
                        );

                        writer.newLine();
                    }
                }

                Path stats = directory.resolve(
                        String.format(
                                Locale.ROOT,
                                "parallelism_p%d_run%s_stats.txt",
                                parallelism,
                                runId
                        )
                );

                Files.writeString(
                        stats,
                        "Parallelism: " + parallelism + "\n" +
                                "Result Updates: " + resultUpdateCount + "\n" +
                                "Unique Orders: " + latestResults.size() + "\n" +
                                "Top-K Output: " + count + "\n",
                        StandardCharsets.UTF_8
                );

                System.out.println(
                        "[SINK] Final Top-10 saved: " + output
                );

            } finally {

                super.close();
            }
        }
    }
}

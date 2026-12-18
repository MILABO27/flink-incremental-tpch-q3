
package com.example;

import com.example.model.Customer;
import com.example.model.Order;
import com.example.model.LineItem;
import com.example.model.Q3Result;

import com.example.source.CustomerFileSource;
import com.example.source.OrderFileSource;
import com.example.source.LineItemFileSource;

import com.example.operator.CustomerOrderJoin;
import com.example.operator.OrderLineItemJoin;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.configuration.Configuration;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;

import java.util.concurrent.TimeUnit;
import java.nio.file.StandardOpenOption;

public class FlinkQ3 {

    // --------------------------------------------------
    // 1. Global experiment configuration
    // --------------------------------------------------

    private static final String DEFAULT_CUSTOMER_PATH =
            "../data/sf0.1/customer.tbl";

    private static final String DEFAULT_ORDER_PATH =
            "../data/sf0.1/orders.tbl";

    private static final String DEFAULT_LINEITEM_PATH =
            "../data/sf0.1/lineitem.tbl";

    private static final String DEFAULT_OUTPUT_DIR =
            "../validation/sf0.1/flink";

    private static final int TOP_K = 10;

    /**
     * Configuration for one cumulative input checkpoint.
     *
     * The record counts represent the number of records
     * read from the beginning of each input file.
     */
    public static class CheckpointConfig {

        public final int checkpointId;

        public final long customerRecords;
        public final long orderRecords;
        public final long lineItemRecords;

        public CheckpointConfig(
                int checkpointId,
                long customerRecords,
                long orderRecords,
                long lineItemRecords) {

            this.checkpointId = checkpointId;
            this.customerRecords = customerRecords;
            this.orderRecords = orderRecords;
            this.lineItemRecords = lineItemRecords;
        }

        public String getCheckpointName() {
            return String.format(
                    Locale.ROOT,
                    "CP%02d",
                    checkpointId
            );
        }

        public String getOutputPath(String outputDir) {
            return Paths.get(
                    outputDir,
                    String.format(
                            Locale.ROOT,
                            "cp%02d.csv",
                            checkpointId
                    )
            ).toString();
        }
    }

    /**
     * Ten cumulative input checkpoints for TPC-H SF0.1.
     *
     * The final checkpoint reads the entire dataset.
     */
    private static final CheckpointConfig[] CHECKPOINTS = {

            new CheckpointConfig(1,
                    1500, 15000, 60057),

            new CheckpointConfig(2,
                    3000, 30000, 120114),

            new CheckpointConfig(3,
                    4500, 45000, 180171),

            new CheckpointConfig(4,
                    6000, 60000, 240228),

            new CheckpointConfig(5,
                    7500, 75000, 300286),

            new CheckpointConfig(6,
                    9000, 90000, 360343),

            new CheckpointConfig(7,
                    10500, 105000, 420400),

            new CheckpointConfig(8,
                    12000, 120000, 480457),

            new CheckpointConfig(9,
                    13500, 135000, 540514),

            new CheckpointConfig(10,
                    15000, 150000, 600572)
    };


    // --------------------------------------------------
    // 2. Main entry
    // --------------------------------------------------

    public static void main(String[] args) throws Exception {

        /*
         * Arguments:
         *
         * args[0]: checkpoint ID or "all"
         *          1-10: run one checkpoint
         *          all:  run CP1-CP10 sequentially
         *
         * args[1]: customer file path (optional)
         * args[2]: orders file path (optional)
         * args[3]: lineitem file path (optional)
         * args[4]: output directory (optional)
         *
         * Examples:
         *
         * 1
         * 5
         * 10
         * all
         */

        String mode = args.length > 0
                ? args[0].trim()
                : "10";

        String customerPath = args.length > 1
                ? args[1]
                : DEFAULT_CUSTOMER_PATH;

        String orderPath = args.length > 2
                ? args[2]
                : DEFAULT_ORDER_PATH;

        String lineItemPath = args.length > 3
                ? args[3]
                : DEFAULT_LINEITEM_PATH;

        String outputDir = args.length > 4
                ? args[4]
                : DEFAULT_OUTPUT_DIR;


        // --------------------------------------------------
        // Run all ten checkpoints
        // --------------------------------------------------

        if ("all".equalsIgnoreCase(mode)) {

            System.out.println(
                    "Starting all ten cumulative checkpoints..."
            );

            for (CheckpointConfig config : CHECKPOINTS) {

                runCheckpoint(
                        config,
                        customerPath,
                        orderPath,
                        lineItemPath,
                        outputDir
                );
            }

            System.out.println(
                    "\nAll checkpoints completed."
            );

        } else {

            // --------------------------------------------------
            // Run one specified checkpoint
            // --------------------------------------------------

            int checkpointId;

            try {
                checkpointId = Integer.parseInt(mode);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(
                        "Invalid argument. Use a checkpoint ID "
                                + "between 1 and 10, or use 'all'."
                );
            }

            CheckpointConfig config =
                    getCheckpointConfig(checkpointId);

            runCheckpoint(
                    config,
                    customerPath,
                    orderPath,
                    lineItemPath,
                    outputDir
            );
        }
    }


    // --------------------------------------------------
    // 3. Find checkpoint configuration
    // --------------------------------------------------

    private static CheckpointConfig getCheckpointConfig(
            int checkpointId) {

        for (CheckpointConfig config : CHECKPOINTS) {

            if (config.checkpointId == checkpointId) {
                return config;
            }
        }

        throw new IllegalArgumentException(
                "Checkpoint ID must be between 1 and 10."
        );
    }


    // --------------------------------------------------
    // 4. Execute one checkpoint
    // --------------------------------------------------

    private static void runCheckpoint(
            CheckpointConfig config,
            String customerPath,
            String orderPath,
            String lineItemPath,
            String outputDir) throws Exception {

        String outputPath = config.getOutputPath(outputDir);

        System.out.println("\n========================================");
        System.out.println(
                "Starting " + config.getCheckpointName()
        );
        System.out.println("========================================");

        System.out.println(
                "CUSTOMER records: " + config.customerRecords
        );

        System.out.println(
                "ORDERS records: " + config.orderRecords
        );

        System.out.println(
                "LINEITEM records: " + config.lineItemRecords
        );

        System.out.println(
                "Output: " + outputPath
        );


        // Create a new execution environment for this checkpoint.
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // Use parallelism 1 for this local experiment.
        env.setParallelism(1);


        // --------------------------------------------------
        // 4.1 Read the three TPC-H tables
        // --------------------------------------------------

        DataStream<Customer> customers =
                addCustomerSource(
                        env,
                        customerPath,
                        config.customerRecords
                );

        DataStream<Order> orders =
                addOrderSource(
                        env,
                        orderPath,
                        config.orderRecords
                );

        DataStream<LineItem> lineItems =
                addLineItemSource(
                        env,
                        lineItemPath,
                        config.lineItemRecords
                );


        // --------------------------------------------------
        // 4.2 Join CUSTOMER and ORDERS
        //     c_custkey = o_custkey
        // --------------------------------------------------

        DataStream<Order> validOrders = customers
                .keyBy(customer -> customer.custKey)
                .connect(
                        orders.keyBy(order -> order.custKey)
                )
                .process(new CustomerOrderJoin());


        // --------------------------------------------------
        // 4.3 Join filtered ORDERS and LINEITEM
        //     o_orderkey = l_orderkey
        // --------------------------------------------------

        DataStream<Q3Result> revenueUpdates = validOrders
                .keyBy(order -> order.orderKey)
                .connect(
                        lineItems.keyBy(lineItem -> lineItem.orderKey)
                )
                .process(new OrderLineItemJoin());


        // --------------------------------------------------
        // 4.4 Keep the latest revenue for each order
        //     and write the final Top-10
        // --------------------------------------------------

        revenueUpdates
                .addSink(
                        new Top10ResultSink(
                                outputPath,
                                TOP_K
                        )
                )
                .name("Top10ResultSink")
                .setParallelism(1);


        // --------------------------------------------------
        // 4.5 Execute this checkpoint
        // --------------------------------------------------

        String jobName = "TPC-H Q3 - " + config.getCheckpointName();

        System.out.println("Starting Flink job: " + jobName);

        long startTime = System.nanoTime();

        env.execute(jobName);

        long endTime = System.nanoTime();

// Convert nanoseconds to seconds
        double executionTimeSeconds =
                (endTime - startTime) / 1_000_000_000.0;

        System.out.println("----------------------------------------");
        System.out.println(config.getCheckpointName()
                + " completed successfully.");
        System.out.printf(
                Locale.ROOT,
                "Flink execution time: %.3f seconds%n",
                executionTimeSeconds
        );
        System.out.println("----------------------------------------");

        saveExecutionTime(
                config.getCheckpointName(),
                executionTimeSeconds,
                "../validation/sf0.1/performance"
        );

        System.out.println("Execution time saved to flink_raw.csv");
        System.out.println("----------------------------------------");
    }



    // --------------------------------------------------
    // 5. Source helper methods
    // --------------------------------------------------

    private static DataStream<Customer> addCustomerSource(
            StreamExecutionEnvironment env,
            String path,
            long limit) {

        return env.addSource(
                new CustomerFileSource(path, limit)
        ).name("Customer Source");
    }


    private static DataStream<Order> addOrderSource(
            StreamExecutionEnvironment env,
            String path,
            long limit) {

        return env.addSource(
                new OrderFileSource(path, limit)
        ).name("Order Source");
    }


    private static DataStream<LineItem> addLineItemSource(
            StreamExecutionEnvironment env,
            String path,
            long limit) {

        return env.addSource(
                new LineItemFileSource(path, limit)
        ).name("LineItem Source");
    }

    private static void saveExecutionTime(
            String checkpointName,
            double executionTimeSeconds,
            String outputDir
    ) throws IOException {

        Path performanceDir = Paths.get(outputDir);
        Files.createDirectories(performanceDir);

        Path csvPath = performanceDir.resolve("flink_raw.csv");

        boolean writeHeader = !Files.exists(csvPath)
                || Files.size(csvPath) == 0;

        try (BufferedWriter writer = Files.newBufferedWriter(
                csvPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        )) {
            if (writeHeader) {
                writer.write("Checkpoint,ExecutionTimeSeconds");
                writer.newLine();
            }

            writer.write(String.format(
                    Locale.ROOT,
                    "%s,%.6f",
                    checkpointName,
                    executionTimeSeconds
            ));
            writer.newLine();
        }
    }


    // --------------------------------------------------
    // 6. Top-10 result sink
    // --------------------------------------------------

    /**
     * Receives cumulative revenue updates.
     *
     * For each orderKey, only the latest Q3Result is retained.
     *
     * After all bounded inputs finish, the sink sorts the final
     * results and writes the Top-K records to a CSV file.
     */
    public static class Top10ResultSink
            extends RichSinkFunction<Q3Result> {

        private final String outputPath;
        private final int topK;

        private transient Map<Long, Q3Result> latestResults;


        public Top10ResultSink(
                String outputPath,
                int topK) {

            this.outputPath = outputPath;
            this.topK = topK;
        }


        @Override
        public void open(Configuration parameters) throws Exception {

            super.open(parameters);

            latestResults = new HashMap<>();
        }


        @Override
        public void invoke(
                Q3Result result,
                Context context) {

            // Each update replaces the previous result
            // for the same order.
            latestResults.put(
                    result.orderKey,
                    result
            );
        }


        @Override
        public void close() throws Exception {

            super.close();

            List<Q3Result> results =
                    new ArrayList<>(latestResults.values());


            // revenue DESC, orderDate ASC, orderKey ASC
            results.sort(
                    Comparator
                            .comparingDouble(
                                    (Q3Result r) -> r.revenue
                            )
                            .reversed()
                            .thenComparing(r -> r.orderDate)
                            .thenComparingLong(r -> r.orderKey)
            );


            int resultCount = results.size();
            int actualTopK = Math.min(topK, resultCount);


            // Create output directory if it does not exist.
            Path output = Paths.get(outputPath);

            Path parent = output.getParent();

            if (parent != null) {
                Files.createDirectories(parent);
            }


            // Write CSV output.
            try (BufferedWriter writer =
                         Files.newBufferedWriter(
                                 output,
                                 StandardCharsets.UTF_8)) {

                writer.write(
                        "orderKey,orderDate,shipPriority,revenue"
                );

                writer.newLine();

                for (int i = 0; i < actualTopK; i++) {

                    Q3Result result = results.get(i);

                    writer.write(
                            result.orderKey + ","
                                    + result.orderDate + ","
                                    + result.shipPriority + ","
                                    + result.revenue
                    );

                    writer.newLine();
                }
            }


            // Print execution summary.
            System.out.println(
                    "Final Q3 result count: " + resultCount
            );

            System.out.println(
                    "Top-" + actualTopK + " results written to: "
                            + output.toAbsolutePath()
            );
        }
    }
}

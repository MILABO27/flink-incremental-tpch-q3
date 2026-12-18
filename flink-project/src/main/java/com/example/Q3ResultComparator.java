package com.example;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public class Q3ResultComparator {

    private static final int CHECKPOINT_COUNT = 10;

    // Revenue comparison tolerance
    private static final double ABSOLUTE_TOLERANCE = 1e-6;
    private static final double RELATIVE_TOLERANCE = 1e-9;

    private static class Result {
        long orderKey;
        String orderDate;
        int shipPriority;
        double revenue;

        Result(long orderKey, String orderDate,
               int shipPriority, double revenue) {
            this.orderKey = orderKey;
            this.orderDate = orderDate;
            this.shipPriority = shipPriority;
            this.revenue = revenue;
        }
    }

    private static class Comparison {
        int flinkCount;
        int postgresCount;
        boolean matched;
        String details;

        Comparison(int flinkCount, int postgresCount,
                   boolean matched, String details) {
            this.flinkCount = flinkCount;
            this.postgresCount = postgresCount;
            this.matched = matched;
            this.details = details;
        }
    }

    public static void main(String[] args) throws IOException {

        // Default paths, relative to the flink-project working directory
        Path flinkDir = Paths.get(
                args.length > 0
                        ? args[0]
                        : "../validation/sf0.1/flink"
        );

        Path postgresDir = Paths.get(
                args.length > 1
                        ? args[1]
                        : "../validation/sf0.1/postgres"
        );

        Path reportPath = Paths.get(
                args.length > 2
                        ? args[2]
                        : "../validation/sf0.1/comparison_report.csv"
        );

        List<Comparison> comparisons = new ArrayList<>();

        System.out.println("========================================");
        System.out.println("       TPC-H Q3 Result Comparison");
        System.out.println("========================================");

        int matchedCheckpoints = 0;

        for (int cp = 1; cp <= CHECKPOINT_COUNT; cp++) {

            String filename = String.format(
                    Locale.ROOT, "cp%02d.csv", cp
            );

            Path flinkFile = flinkDir.resolve(filename);
            Path postgresFile = postgresDir.resolve(filename);

            System.out.println();
            System.out.println("Comparing CP" + String.format("%02d", cp));

            if (!Files.exists(flinkFile)) {
                throw new IOException(
                        "Flink result file not found: " + flinkFile
                );
            }

            if (!Files.exists(postgresFile)) {
                throw new IOException(
                        "PostgreSQL result file not found: " + postgresFile
                );
            }

            List<Result> flinkResults = readResults(flinkFile);
            List<Result> postgresResults = readResults(postgresFile);

            Comparison comparison = compare(
                    flinkResults, postgresResults
            );

            comparisons.add(comparison);

            if (comparison.matched) {
                matchedCheckpoints++;
                System.out.println("Status: PASS");
            } else {
                System.out.println("Status: FAIL");
            }

            System.out.println(
                    "Flink records: " + comparison.flinkCount
            );
            System.out.println(
                    "PostgreSQL records: " + comparison.postgresCount
            );

            if (!comparison.details.isEmpty()) {
                System.out.println("Details: " + comparison.details);
            }
        }

        writeReport(reportPath, comparisons);

        System.out.println();
        System.out.println("========================================");
        System.out.println("             Final Summary");
        System.out.println("========================================");
        System.out.println(
                "Total checkpoints: " + CHECKPOINT_COUNT
        );
        System.out.println(
                "Matched checkpoints: " + matchedCheckpoints
        );
        System.out.println(
                "Mismatched checkpoints: "
                        + (CHECKPOINT_COUNT - matchedCheckpoints)
        );
        System.out.println("Report saved to: " + reportPath.toAbsolutePath());

        if (matchedCheckpoints == CHECKPOINT_COUNT) {
            System.out.println("Overall result: ALL PASS");
        } else {
            System.out.println("Overall result: SOME CHECKPOINTS FAILED");
        }
    }

    /**
     * Read Q3 results from a CSV file.
     */
    private static List<Result> readResults(Path file)
            throws IOException {

        List<String> lines = Files.readAllLines(
                file, StandardCharsets.UTF_8
        );

        List<Result> results = new ArrayList<>();

        if (lines.isEmpty()) {
            return results;
        }

        // Parse and normalize the CSV header
        List<String> header = parseCsvLine(lines.get(0));

        Map<String, Integer> columnIndex = new HashMap<>();

        for (int i = 0; i < header.size(); i++) {
            String column = header.get(i)
                    .replace("\uFEFF", "")
                    .trim()
                    .replace("\"", "")
                    .toLowerCase(Locale.ROOT);

            columnIndex.put(column, i);
        }

        int orderKeyIndex = findColumn(
                columnIndex, "orderkey", "l_orderkey"
        );
        int orderDateIndex = findColumn(
                columnIndex, "orderdate", "o_orderdate"
        );
        int shipPriorityIndex = findColumn(
                columnIndex, "shippriority", "o_shippriority"
        );
        int revenueIndex = findColumn(
                columnIndex, "revenue"
        );

        if (orderKeyIndex < 0
                || orderDateIndex < 0
                || shipPriorityIndex < 0
                || revenueIndex < 0) {

            throw new IOException(
                    "Required columns not found in CSV: " + file
                            + "\nExpected: orderkey, orderdate, "
                            + "shippriority, revenue"
                            + "\nActual header: " + header
            );
        }

        Set<Long> seenOrderKeys = new HashSet<>();

        for (int lineNumber = 1; lineNumber < lines.size(); lineNumber++) {

            String line = lines.get(lineNumber).trim();

            if (line.isEmpty()) {
                continue;
            }

            List<String> values = parseCsvLine(line);

            int maxIndex = Math.max(
                    Math.max(orderKeyIndex, orderDateIndex),
                    Math.max(shipPriorityIndex, revenueIndex)
            );

            if (values.size() <= maxIndex) {
                throw new IOException(
                        "Invalid CSV row at " + file
                                + ", line " + (lineNumber + 1)
                );
            }

            try {
                long orderKey = Long.parseLong(
                        values.get(orderKeyIndex).trim()
                );

                String orderDate = values.get(orderDateIndex).trim();

                int shipPriority = Integer.parseInt(
                        values.get(shipPriorityIndex).trim()
                );

                double revenue = Double.parseDouble(
                        values.get(revenueIndex).trim()
                );

                if (!Double.isFinite(revenue)) {
                    throw new IllegalArgumentException(
                            "Revenue is not a finite number"
                    );
                }

                if (!seenOrderKeys.add(orderKey)) {
                    throw new IOException(
                            "Duplicate orderKey " + orderKey
                                    + " in " + file
                    );
                }

                results.add(new Result(
                        orderKey,
                        orderDate,
                        shipPriority,
                        revenue
                ));

            } catch (NumberFormatException e) {
                throw new IOException(
                        "Invalid value at " + file
                                + ", line " + (lineNumber + 1)
                                + ": " + line,
                        e
                );
            }
        }

        return results;
    }

    /**
     * Find a column using alternative column names.
     */
    private static int findColumn(
            Map<String, Integer> columnIndex,
            String... candidates) {

        for (String candidate : candidates) {
            Integer index = columnIndex.get(
                    candidate.toLowerCase(Locale.ROOT)
            );

            if (index != null) {
                return index;
            }
        }

        return -1;
    }

    /**
     * Compare Flink and PostgreSQL results for one checkpoint.
     */
    private static Comparison compare(
            List<Result> flinkResults,
            List<Result> postgresResults) {

        List<String> errors = new ArrayList<>();

        Map<Long, Result> flinkMap = toMap(flinkResults);
        Map<Long, Result> postgresMap = toMap(postgresResults);

        if (flinkResults.size() != postgresResults.size()) {
            errors.add(
                    "Record count differs: Flink="
                            + flinkResults.size()
                            + ", PostgreSQL="
                            + postgresResults.size()
            );
        }

        Set<Long> flinkKeys = flinkMap.keySet();
        Set<Long> postgresKeys = postgresMap.keySet();

        Set<Long> missingInPostgres = new TreeSet<>(flinkKeys);
        missingInPostgres.removeAll(postgresKeys);

        Set<Long> missingInFlink = new TreeSet<>(postgresKeys);
        missingInFlink.removeAll(flinkKeys);

        if (!missingInPostgres.isEmpty()) {
            errors.add(
                    "Missing in PostgreSQL: " + missingInPostgres
            );
        }

        if (!missingInFlink.isEmpty()) {
            errors.add(
                    "Missing in Flink: " + missingInFlink
            );
        }

        // Compare fields for orders present in both result sets
        for (Long orderKey : flinkKeys) {

            Result flink = flinkMap.get(orderKey);
            Result postgres = postgresMap.get(orderKey);

            if (postgres == null) {
                continue;
            }

            if (!flink.orderDate.equals(postgres.orderDate)) {
                errors.add(
                        "Order " + orderKey
                                + ": orderDate differs (Flink="
                                + flink.orderDate
                                + ", PostgreSQL="
                                + postgres.orderDate + ")"
                );
            }

            if (flink.shipPriority != postgres.shipPriority) {
                errors.add(
                        "Order " + orderKey
                                + ": shipPriority differs (Flink="
                                + flink.shipPriority
                                + ", PostgreSQL="
                                + postgres.shipPriority + ")"
                );
            }

            if (!revenueEquals(flink.revenue, postgres.revenue)) {
                errors.add(
                        "Order " + orderKey
                                + ": revenue differs (Flink="
                                + flink.revenue
                                + ", PostgreSQL="
                                + postgres.revenue + ")"
                );
            }
        }

        // Compare the ranking order as well
        int commonSize = Math.min(
                flinkResults.size(), postgresResults.size()
        );

        for (int i = 0; i < commonSize; i++) {

            long flinkKey = flinkResults.get(i).orderKey;
            long postgresKey = postgresResults.get(i).orderKey;

            if (flinkKey != postgresKey) {
                errors.add(
                        "Ranking differs at position " + (i + 1)
                                + ": Flink orderKey=" + flinkKey
                                + ", PostgreSQL orderKey=" + postgresKey
                );
                break;
            }
        }

        boolean matched = errors.isEmpty();

        return new Comparison(
                flinkResults.size(),
                postgresResults.size(),
                matched,
                String.join(" | ", errors)
        );
    }

    private static Map<Long, Result> toMap(List<Result> results) {

        Map<Long, Result> map = new HashMap<>();

        for (Result result : results) {
            map.put(result.orderKey, result);
        }

        return map;
    }

    /**
     * Compare revenue using absolute and relative tolerance.
     */
    private static boolean revenueEquals(double a, double b) {

        double difference = Math.abs(a - b);

        double tolerance = Math.max(
                ABSOLUTE_TOLERANCE,
                RELATIVE_TOLERANCE * Math.max(Math.abs(a), Math.abs(b))
        );

        return difference <= tolerance;
    }

    /**
     * Parse one CSV line, including quoted fields.
     */
    private static List<String> parseCsvLine(String line) {

        List<String> values = new ArrayList<>();
        StringBuilder current = new StringBuilder();

        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {

            char ch = line.charAt(i);

            if (ch == '"') {

                if (inQuotes
                        && i + 1 < line.length()
                        && line.charAt(i + 1) == '"') {

                    current.append('"');
                    i++;

                } else {
                    inQuotes = !inQuotes;
                }

            } else if (ch == ',' && !inQuotes) {

                values.add(current.toString());
                current.setLength(0);

            } else {
                current.append(ch);
            }
        }

        values.add(current.toString());

        return values;
    }

    /**
     * Write a summary CSV report.
     */
    private static void writeReport(
            Path reportPath,
            List<Comparison> comparisons) throws IOException {

        Path parent = reportPath.toAbsolutePath().getParent();

        if (parent != null) {
            Files.createDirectories(parent);
        }

        try (BufferedWriter writer = Files.newBufferedWriter(
                reportPath,
                StandardCharsets.UTF_8
        )) {

            writer.write(
                    "checkpoint,flink_count,postgres_count,status,details"
            );
            writer.newLine();

            for (int i = 0; i < comparisons.size(); i++) {

                Comparison c = comparisons.get(i);

                String checkpoint = String.format(
                        Locale.ROOT, "CP%02d", i + 1
                );

                String status = c.matched ? "PASS" : "FAIL";

                writer.write(
                        checkpoint + ","
                                + c.flinkCount + ","
                                + c.postgresCount + ","
                                + status + ","
                                + csvEscape(c.details)
                );

                writer.newLine();
            }
        }
    }

    /**
     * Escape a CSV field.
     */
    private static String csvEscape(String value) {

        if (value == null) {
            return "";
        }

        return "\""
                + value.replace("\"", "\"\"")
                + "\"";
    }
}
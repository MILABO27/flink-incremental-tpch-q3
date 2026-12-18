package com.example;

import com.example.model.Customer;
import com.example.model.LineItem;
import com.example.model.Order;
import com.example.model.Q3Result;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** One long-running Flink job for cumulative incremental TPC-H Q3. */
public class FlinkQ3IncrementalSF1 {

    private static final String DEFAULT_CUSTOMER_PATH = "../data/sf1.0/customer.tbl";
    private static final String DEFAULT_ORDER_PATH = "../data/sf1.0/orders.tbl";
    private static final String DEFAULT_LINEITEM_PATH = "../data/sf1.0/lineitem.tbl";
    private static final String DEFAULT_OUTPUT_ROOT = "../validation/sf1.0";

    private static final int TOP_K = 10;
    private static final String TARGET_SEGMENT = "BUILDING";
    private static final String ORDER_DATE_LIMIT = "1995-03-15";
    private static final String SHIP_DATE_LIMIT = "1995-03-15";
    private static final long MARKER_KEY = Long.MIN_VALUE;

    private static final int NUM_BATCHES = 10;

    /**
     * Counts the actual non-empty records in each generated TPC-H file and
     * divides each table into ten nearly equal incremental batches.
     * This avoids assuming an exact LINEITEM row count for SF1.0.
     */
    private static BatchConfig[] buildBatches(
            String customerPath, String orderPath, String lineItemPath) throws IOException {
        long customers = countRecords(customerPath);
        long orders = countRecords(orderPath);
        long lineItems = countRecords(lineItemPath);

        System.out.printf(Locale.ROOT,
                "[CONFIG] Actual records: CUSTOMER=%d, ORDERS=%d, LINEITEM=%d%n",
                customers, orders, lineItems);

        BatchConfig[] batches = new BatchConfig[NUM_BATCHES];
        for (int i = 0; i < NUM_BATCHES; i++) {
            batches[i] = new BatchConfig(
                    i + 1,
                    recordsForBatch(customers, i),
                    recordsForBatch(orders, i),
                    recordsForBatch(lineItems, i));
        }
        return batches;
    }

    private static long countRecords(String filePath) throws IOException {
        long count = 0;
        try (BufferedReader reader = Files.newBufferedReader(
                Paths.get(filePath), StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.trim().isEmpty()) count++;
            }
        }
        return count;
    }

    private static long recordsForBatch(long total, int zeroBasedBatch) {
        long base = total / NUM_BATCHES;
        long remainder = total % NUM_BATCHES;
        return base + (zeroBasedBatch < remainder ? 1 : 0);
    }

    private static class BatchConfig implements java.io.Serializable {

        private static final long serialVersionUID = 1L;

        final int id;
        final long customerCount;
        final long orderCount;
        final long lineItemCount;

        BatchConfig(int id, long customerCount,
                    long orderCount, long lineItemCount) {
            this.id = id;
            this.customerCount = customerCount;
            this.orderCount = orderCount;
            this.lineItemCount = lineItemCount;
        }

        String name() {
            return String.format(Locale.ROOT, "CP%02d", id);
        }
    }

    /** Tagged record/marker transported through one ordered stream. */
    public static class Event {
        public String type;
        public long key;
        public int batchId;
        public long timestampNanos;
        public Customer customer;
        public Order order;
        public LineItem lineItem;
        public Q3Result result;

        public Event() {}

        static Event customer(Customer value, int batchId) {
            Event e = new Event(); e.type = "CUSTOMER"; e.key = value.custKey;
            e.batchId = batchId; e.customer = value; return e;
        }
        static Event order(Order value, int batchId) {
            Event e = new Event(); e.type = "ORDER"; e.key = value.custKey;
            e.batchId = batchId; e.order = value; return e;
        }
        static Event joinedOrder(Order value, int batchId) {
            Event e = new Event(); e.type = "ORDER"; e.key = value.orderKey;
            e.batchId = batchId; e.order = value; return e;
        }
        static Event lineItem(LineItem value, int batchId) {
            Event e = new Event(); e.type = "LINEITEM"; e.key = value.orderKey;
            e.batchId = batchId; e.lineItem = value; return e;
        }
        static Event marker(String type, int batchId) {
            Event e = new Event(); e.type = type; e.key = MARKER_KEY;
            e.batchId = batchId;
            if ("START".equals(type)) e.timestampNanos = System.nanoTime();
            return e;
        }
        static Event result(Q3Result value, int batchId) {
            Event e = new Event(); e.type = "RESULT"; e.key = value.orderKey;
            e.batchId = batchId; e.result = value; return e;
        }
    }

    public static void main(String[] args) throws Exception {
        String customerPath = args.length > 0 ? args[0] : DEFAULT_CUSTOMER_PATH;
        String orderPath = args.length > 1 ? args[1] : DEFAULT_ORDER_PATH;
        String lineItemPath = args.length > 2 ? args[2] : DEFAULT_LINEITEM_PATH;
        String outputRoot = args.length > 3 ? args[3] : DEFAULT_OUTPUT_ROOT;

        // Count the actual generated SF1.0 rows and split them into ten deltas.
        // This pre-scan happens before the Flink job and is not included in batch timings.
        BatchConfig[] batches = buildBatches(customerPath, orderPath, lineItemPath);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Event> events = env.addSource(new IncrementalBatchSource(
                customerPath, orderPath, lineItemPath, batches))
                .name("Incremental Batch Source").setParallelism(1);

        DataStream<Event> customerOrderEvents = events
                .keyBy(event -> event.key)
                .process(new IncrementalCustomerOrderJoin())
                .name("Incremental Customer-Order Join").setParallelism(1);

        DataStream<Event> resultEvents = customerOrderEvents
                .keyBy(event -> event.key)
                .process(new IncrementalOrderLineItemJoin())
                .name("Incremental Order-LineItem Join").setParallelism(1);

        resultEvents.addSink(new IncrementalResultSink(outputRoot, TOP_K, batches))
                .name("Incremental Result Sink").setParallelism(1);

        env.execute("TPC-H Q3 SF1.0 - One Job Incremental Processing");
    }

    /** Opens the three files once and reads only each batch's new records. */
    public static class IncrementalBatchSource extends RichSourceFunction<Event> {
        private final String customerPath, orderPath, lineItemPath;
        private final BatchConfig[] batches;
        private volatile boolean running = true;

        public IncrementalBatchSource(String customerPath, String orderPath,
                                      String lineItemPath, BatchConfig[] batches) {
            this.customerPath = customerPath;
            this.orderPath = orderPath;
            this.lineItemPath = lineItemPath;
            this.batches = batches;
        }

        @Override
        public void run(SourceContext<Event> ctx) throws Exception {
            try (BufferedReader cr = Files.newBufferedReader(Paths.get(customerPath), StandardCharsets.UTF_8);
                 BufferedReader or = Files.newBufferedReader(Paths.get(orderPath), StandardCharsets.UTF_8);
                 BufferedReader lr = Files.newBufferedReader(Paths.get(lineItemPath), StandardCharsets.UTF_8)) {
                for (BatchConfig batch : batches) {
                    if (!running) break;
                    collect(ctx, Event.marker("START", batch.id));
                    readCustomers(cr, batch, ctx);
                    readOrders(or, batch, ctx);
                    readLineItems(lr, batch, ctx);
                    collect(ctx, Event.marker("END", batch.id));
                    System.out.printf(Locale.ROOT,
                            "[SOURCE] CP%02d emitted C=%d, O=%d, L=%d%n",
                            batch.id, batch.customerCount, batch.orderCount, batch.lineItemCount);
                }
            }
        }

        private void readCustomers(BufferedReader reader, BatchConfig b, SourceContext<Event> ctx)
                throws IOException {
            for (long i = 0; i < b.customerCount && running;) {
                String line = reader.readLine();
                if (line == null) throw new IOException("CUSTOMER file ended early at CP" + b.id);
                if (line.trim().isEmpty()) continue;
                String[] f = line.split("\\|", -1);
                if (f.length < 8) throw new IOException("Invalid CUSTOMER row: " + line);
                Customer c = new Customer(Long.parseLong(f[0].trim()), f[1].trim(), f[6].trim());
                collect(ctx, Event.customer(c, b.id)); i++;
            }
        }

        private void readOrders(BufferedReader reader, BatchConfig b, SourceContext<Event> ctx)
                throws IOException {
            for (long i = 0; i < b.orderCount && running;) {
                String line = reader.readLine();
                if (line == null) throw new IOException("ORDERS file ended early at CP" + b.id);
                if (line.trim().isEmpty()) continue;
                String[] f = line.split("\\|", -1);
                if (f.length < 9) throw new IOException("Invalid ORDERS row: " + line);
                String date = f[4].trim(); LocalDate.parse(date);
                Order o = new Order(Long.parseLong(f[0].trim()), Long.parseLong(f[1].trim()),
                        date, Integer.parseInt(f[7].trim()));
                collect(ctx, Event.order(o, b.id)); i++;
            }
        }

        private void readLineItems(BufferedReader reader, BatchConfig b, SourceContext<Event> ctx)
                throws IOException {
            for (long i = 0; i < b.lineItemCount && running;) {
                String line = reader.readLine();
                if (line == null) throw new IOException("LINEITEM file ended early at CP" + b.id);
                if (line.trim().isEmpty()) continue;
                String[] f = line.split("\\|", -1);
                if (f.length < 16) throw new IOException("Invalid LINEITEM row: " + line);
                String date = f[10].trim(); LocalDate.parse(date);
                LineItem item = new LineItem(Long.parseLong(f[0].trim()),
                        Double.parseDouble(f[5].trim()), Double.parseDouble(f[6].trim()), date);
                collect(ctx, Event.lineItem(item, b.id)); i++;
            }
        }

        private void collect(SourceContext<Event> ctx, Event event) {
            synchronized (ctx.getCheckpointLock()) {
                if (running) ctx.collect(event);
            }
        }

        @Override public void cancel() { running = false; }
    }

    /** First stateful join: CUSTOMER.custKey = ORDERS.custKey. */
    public static class IncrementalCustomerOrderJoin
            extends KeyedProcessFunction<Long, Event, Event> {
        private transient ValueState<Customer> customerState;
        private transient MapState<Long, Order> pendingOrders;

        @Override
        public void open(Configuration parameters) throws Exception {
            customerState = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "incremental-customer-state", Customer.class));
            pendingOrders = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "incremental-pending-orders", Long.class, Order.class));
        }

        @Override
        public void processElement(Event event, Context ctx, Collector<Event> out) throws Exception {
            switch (event.type) {
                case "START": case "END": case "LINEITEM":
                    out.collect(event); break;
                case "CUSTOMER": {
                    Customer c = event.customer;
                    customerState.update(c);
                    if (!TARGET_SEGMENT.equals(c.marketSegment)) {
                        List<Long> remove = new ArrayList<>();
                        for (Long orderKey : pendingOrders.keys()) remove.add(orderKey);
                        for (Long orderKey : remove) pendingOrders.remove(orderKey);
                        break;
                    }
                    List<Long> matched = new ArrayList<>();
                    for (Map.Entry<Long, Order> entry : pendingOrders.entries()) {
                        if (isValidOrderDate(entry.getValue()))
                            out.collect(Event.joinedOrder(entry.getValue(), event.batchId));
                        matched.add(entry.getKey());
                    }
                    for (Long orderKey : matched) pendingOrders.remove(orderKey);
                    break;
                }
                case "ORDER": {
                    Order order = event.order;
                    if (!isValidOrderDate(order)) break;
                    Customer c = customerState.value();
                    if (c == null) pendingOrders.put(order.orderKey, order);
                    else if (TARGET_SEGMENT.equals(c.marketSegment))
                        out.collect(Event.joinedOrder(order, event.batchId));
                    break;
                }
                default: throw new IllegalArgumentException("Unknown event type in first join: " + event.type);
            }
        }

        private boolean isValidOrderDate(Order o) {
            return o.orderDate != null && o.orderDate.compareTo(ORDER_DATE_LIMIT) < 0;
        }
    }

    /** Second stateful join and per-order revenue aggregation. */
    public static class IncrementalOrderLineItemJoin
            extends KeyedProcessFunction<Long, Event, Event> {
        private transient ValueState<Order> orderState;
        private transient ValueState<BigDecimal> revenueState;
        private transient ListState<LineItem> pendingLineItems;

        @Override
        public void open(Configuration parameters) throws Exception {
            orderState = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "incremental-order-state", Order.class));
            revenueState = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "incremental-revenue-state", BigDecimal.class));
            pendingLineItems = getRuntimeContext().getListState(new ListStateDescriptor<>(
                    "incremental-pending-lineitems", LineItem.class));
        }

        @Override
        public void processElement(Event event, Context ctx, Collector<Event> out) throws Exception {
            switch (event.type) {
                case "START": case "END":
                    out.collect(event); break;
                case "ORDER": {
                    Order order = event.order;
                    orderState.update(order);
                    BigDecimal revenue = revenueState.value();
                    if (revenue == null) revenue = BigDecimal.ZERO;
                    for (LineItem item : pendingLineItems.get()) {
                        if (isValidShipDate(item)) {
                            revenue = addRevenue(revenue, item);
                            revenueState.update(revenue);
                            out.collect(Event.result(createResult(order, revenue), event.batchId));
                        }
                    }
                    pendingLineItems.clear();
                    break;
                }
                case "LINEITEM": {
                    LineItem item = event.lineItem;
                    if (!isValidShipDate(item)) break;
                    Order order = orderState.value();
                    if (order == null) {
                        pendingLineItems.add(item); break;
                    }
                    BigDecimal revenue = revenueState.value();
                    if (revenue == null) revenue = BigDecimal.ZERO;
                    revenue = addRevenue(revenue, item);
                    revenueState.update(revenue);
                    out.collect(Event.result(createResult(order, revenue), event.batchId));
                    break;
                }
                default: throw new IllegalArgumentException("Unknown event type in second join: " + event.type);
            }
        }

        private boolean isValidShipDate(LineItem item) {
            return item.shipDate != null && item.shipDate.compareTo(SHIP_DATE_LIMIT) > 0;
        }
        private BigDecimal addRevenue(BigDecimal current, LineItem item) {
            BigDecimal price = BigDecimal.valueOf(item.extendedPrice);
            BigDecimal discount = BigDecimal.valueOf(item.discount);
            return current.add(price.multiply(BigDecimal.ONE.subtract(discount)));
        }
        private Q3Result createResult(Order order, BigDecimal revenue) {
            return new Q3Result(order.orderKey, order.orderDate,
                    order.shipPriority, revenue.doubleValue());
        }
    }

    /** Measures marker-to-marker batch latency and writes each batch Top-10. */
    public static class IncrementalResultSink extends RichSinkFunction<Event> {
        private final String outputRoot;
        private final int topK;
        private final BatchConfig[] batches;
        private transient Map<Long, Q3Result> latestResults;
        private transient Map<Integer, Long> batchStartNanos;
        private transient BufferedWriter performanceWriter;

        public IncrementalResultSink(String outputRoot, int topK, BatchConfig[] batches) {
            this.outputRoot = outputRoot;
            this.topK = topK;
            this.batches = batches;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            latestResults = new HashMap<>();
            batchStartNanos = new HashMap<>();
            Path dir = Paths.get(outputRoot, "performance");
            Files.createDirectories(dir);
            Path csv = dir.resolve("flink_incremental_raw.csv");
            boolean header = !Files.exists(csv) || Files.size(csv) == 0;
            performanceWriter = Files.newBufferedWriter(csv, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            if (header) {
                performanceWriter.write("Batch,CustomerDelta,OrderDelta,LineItemDelta,ProcessingTimeMs");
                performanceWriter.newLine(); performanceWriter.flush();
            }
        }

        @Override
        public void invoke(Event event, Context context) throws Exception {
            if ("RESULT".equals(event.type)) {
                latestResults.put(event.result.orderKey, event.result); return;
            }
            if ("START".equals(event.type)) {
                batchStartNanos.put(event.batchId, event.timestampNanos); return;
            }
            if ("END".equals(event.type)) {
                Long start = batchStartNanos.remove(event.batchId);
                if (start == null) throw new IllegalStateException("Missing START for CP" + event.batchId);
                long end = System.nanoTime(); // stop before Top-K snapshot I/O
                double elapsedMs = (end - start) / 1_000_000.0;
                BatchConfig b = batches[event.batchId - 1];
                performanceWriter.write(String.format(Locale.ROOT, "CP%02d,%d,%d,%d,%.3f",
                        event.batchId, b.customerCount, b.orderCount, b.lineItemCount, elapsedMs));
                performanceWriter.newLine(); performanceWriter.flush();
                writeTopKSnapshot(event.batchId);
                System.out.printf(Locale.ROOT, "[INCREMENTAL] CP%02d completed in %.3f ms%n",
                        event.batchId, elapsedMs);
            }
        }

        private void writeTopKSnapshot(int batchId) throws IOException {
            List<Q3Result> results = new ArrayList<>(latestResults.values());
            results.sort(Comparator.comparingDouble((Q3Result r) -> r.revenue).reversed()
                    .thenComparing(r -> r.orderDate).thenComparingLong(r -> r.orderKey));
            int count = Math.min(topK, results.size());
            Path dir = Paths.get(outputRoot, "flink_incremental");
            Files.createDirectories(dir);
            Path output = dir.resolve(String.format(Locale.ROOT, "cp%02d.csv", batchId));
            try (BufferedWriter writer = Files.newBufferedWriter(output, StandardCharsets.UTF_8)) {
                writer.write("orderKey,orderDate,shipPriority,revenue"); writer.newLine();
                for (int i = 0; i < count; i++) {
                    Q3Result r = results.get(i);
                    writer.write(r.orderKey + "," + r.orderDate + "," + r.shipPriority + "," + r.revenue);
                    writer.newLine();
                }
            }
        }

        @Override
        public void close() throws Exception {
            try { if (performanceWriter != null) performanceWriter.close(); }
            finally { super.close(); }
        }
    }
}

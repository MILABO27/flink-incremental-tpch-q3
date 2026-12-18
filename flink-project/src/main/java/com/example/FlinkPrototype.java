
package com.example;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.util.Collector;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class FlinkPrototype {

    // ==================== 数据模型 ====================

    public static class Customer implements Serializable {
        public long custKey;
        public String name;

        public Customer() {
        }

        public Customer(long custKey, String name) {
            this.custKey = custKey;
            this.name = name;
        }

        @Override
        public String toString() {
            return "Customer{" +
                    "custKey=" + custKey +
                    ", name='" + name + '\'' +
                    '}';
        }
    }

    public static class Order implements Serializable {
        public long orderKey;
        public long custKey;
        public double totalPrice;

        public Order() {
        }

        public Order(long orderKey, long custKey, double totalPrice) {
            this.orderKey = orderKey;
            this.custKey = custKey;
            this.totalPrice = totalPrice;
        }

        @Override
        public String toString() {
            return "Order{" +
                    "orderKey=" + orderKey +
                    ", custKey=" + custKey +
                    ", totalPrice=" + totalPrice +
                    '}';
        }
    }

    public static class JoinResult implements Serializable {
        public long orderKey;
        public long custKey;
        public String customerName;
        public double totalPrice;

        public JoinResult() {
        }

        public JoinResult(Order order, Customer customer) {
            this.orderKey = order.orderKey;
            this.custKey = order.custKey;
            this.customerName = customer.name;
            this.totalPrice = order.totalPrice;
        }

        @Override
        public String toString() {
            return "JoinResult{" +
                    "orderKey=" + orderKey +
                    ", custKey=" + custKey +
                    ", customerName='" + customerName + '\'' +
                    ", totalPrice=" + totalPrice +
                    '}';
        }
    }

    // ==================== CUSTOMER 数据源 ====================

    public static class CustomerFileSource
            extends RichParallelSourceFunction<Customer> {

        private final String path;
        private volatile boolean running = true;

        public CustomerFileSource(String path) {
            this.path = path;
        }

        @Override
        public void run(SourceContext<Customer> ctx) throws Exception {
            long count = 0;

            try (BufferedReader reader =
                         new BufferedReader(new FileReader(path))) {

                String line;

                while (running && (line = reader.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }

                    String[] fields = line.split("\\|", -1);

                    if (fields.length < 2) {
                        throw new IllegalArgumentException(
                                "Invalid CUSTOMER record: " + line);
                    }

                    Customer customer = new Customer(
                            Long.parseLong(fields[0].trim()),
                            fields[1]
                    );

                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(customer);
                    }

                    count++;
                }
            }

            System.out.println(
                    "[CUSTOMER SOURCE] Finished. Records = " + count);
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    // ==================== ORDERS 数据源 ====================

    public static class OrderFileSource
            extends RichParallelSourceFunction<Order> {

        private final String path;
        private volatile boolean running = true;

        public OrderFileSource(String path) {
            this.path = path;
        }

        @Override
        public void run(SourceContext<Order> ctx) throws Exception {
            long count = 0;

            try (BufferedReader reader =
                         new BufferedReader(new FileReader(path))) {

                String line;

                while (running && (line = reader.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }

                    String[] fields = line.split("\\|", -1);

                    if (fields.length < 4) {
                        throw new IllegalArgumentException(
                                "Invalid ORDERS record: " + line);
                    }

                    Order order = new Order(
                            Long.parseLong(fields[0].trim()),
                            Long.parseLong(fields[1].trim()),
                            Double.parseDouble(fields[3].trim())
                    );

                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(order);
                    }

                    count++;
                }
            }

            System.out.println(
                    "[ORDERS SOURCE] Finished. Records = " + count);
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    // ==================== 增量 JOIN 算子 ====================

    public static class CustomerOrderJoin
            extends KeyedCoProcessFunction<
            Long, Customer, Order, JoinResult> {

        // 当前 custKey 对应的客户记录
        private transient ValueState<Customer> customerState;

        // 当前 custKey 下尚未匹配的订单
        private transient MapState<Long, Order> pendingOrders;

        @Override
        public void open(Configuration parameters) throws Exception {
            customerState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>(
                            "customerState",
                            Customer.class
                    )
            );

            pendingOrders = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "pendingOrders",
                            Long.class,
                            Order.class
                    )
            );
        }

        // 输入流 1：CUSTOMER
        @Override
        public void processElement1(
                Customer customer,
                Context ctx,
                Collector<JoinResult> out) throws Exception {

            customerState.update(customer);

            List<Long> matchedOrderKeys = new ArrayList<>();

            // 客户记录到达后，检查之前暂存的订单
            for (Map.Entry<Long, Order> entry : pendingOrders.entries()) {
                Order order = entry.getValue();

                out.collect(new JoinResult(order, customer));
                matchedOrderKeys.add(entry.getKey());
            }

            // 清理已经匹配的订单
            for (Long orderKey : matchedOrderKeys) {
                pendingOrders.remove(orderKey);
            }
        }

        // 输入流 2：ORDERS
        @Override
        public void processElement2(
                Order order,
                Context ctx,
                Collector<JoinResult> out) throws Exception {

            Customer customer = customerState.value();

            if (customer != null) {
                // 客户已存在，直接输出 Join 结果
                out.collect(new JoinResult(order, customer));
            } else {
                // 客户尚未到达，暂存订单等待匹配
                pendingOrders.put(order.orderKey, order);
            }
        }
    }

    // ==================== 结果统计 ====================

    public static class JoinResultCounter
            extends RichFlatMapFunction<JoinResult, JoinResult> {

        private long count;

        @Override
        public void open(Configuration parameters) {
            count = 0;
        }

        @Override
        public void flatMap(
                JoinResult result,
                Collector<JoinResult> out) {

            count++;
            out.collect(result);
        }

        @Override
        public void close() {
            System.out.println(
                    "[JOIN SUMMARY] Results emitted by this operator = "
                            + count);
        }
    }

    // ==================== 程序入口 ====================

    public static void main(String[] args) throws Exception {

        if (args.length < 2) {
            throw new IllegalArgumentException(
                    "Usage: FlinkPrototype <customer.tbl> <orders.tbl>");
        }

        String customerPath = args[0];
        String ordersPath = args[1];

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // 本地原型使用单并行度，方便观察输出
        env.setParallelism(1);

        DataStream<Customer> customers = env.addSource(
                new CustomerFileSource(customerPath)
        ).name("TPC-H Customer Source");

        DataStream<Order> orders = env.addSource(
                new OrderFileSource(ordersPath)
        ).name("TPC-H Orders Source");

        DataStream<JoinResult> results = customers
                .keyBy(customer -> customer.custKey)
                .connect(orders.keyBy(order -> order.custKey))
                .process(new CustomerOrderJoin())
                .name("Incremental Customer-Orders Join");

        results
                .flatMap(new JoinResultCounter())
                .name("Join Result Counter")
                .print("JOIN RESULT");

        env.execute("TPC-H Customer Orders Incremental Join");
    }
}

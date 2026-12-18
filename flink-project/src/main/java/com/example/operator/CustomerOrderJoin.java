
package com.example.operator;

import com.example.model.Customer;
import com.example.model.Order;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class CustomerOrderJoin
        extends KeyedCoProcessFunction<
        Long, Customer, Order, Order> {

    private static final String TARGET_SEGMENT = "BUILDING";
    private static final String ORDER_DATE_LIMIT = "1995-03-15";

    // 保存当前 custKey 对应的客户
    private transient ValueState<Customer> customerState;

    // 暂存尚未匹配客户的订单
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
            Collector<Order> out) throws Exception {

        customerState.update(customer);

        // 如果客户不是 BUILDING，则清除暂存订单
        if (!TARGET_SEGMENT.equals(customer.marketSegment)) {

            List<Long> keysToRemove = new ArrayList<>();

            for (Long orderKey : pendingOrders.keys()) {
                keysToRemove.add(orderKey);
            }

            for (Long orderKey : keysToRemove) {
                pendingOrders.remove(orderKey);
            }

            return;
        }

        // 客户已经到达，处理之前暂存的订单
        List<Long> matchedKeys = new ArrayList<>();

        for (Map.Entry<Long, Order> entry : pendingOrders.entries()) {

            Order order = entry.getValue();

            if (isValidOrderDate(order)) {
                out.collect(order);
            }

            matchedKeys.add(entry.getKey());
        }

        // 清理已经处理的订单
        for (Long orderKey : matchedKeys) {
            pendingOrders.remove(orderKey);
        }
    }

    // 输入流 2：ORDERS
    @Override
    public void processElement2(
            Order order,
            Context ctx,
            Collector<Order> out) throws Exception {

        // 先进行订单日期过滤
        if (!isValidOrderDate(order)) {
            return;
        }

        Customer customer = customerState.value();

        if (customer == null) {

            // 客户还未到达，暂存订单
            pendingOrders.put(order.orderKey, order);

        } else if (TARGET_SEGMENT.equals(customer.marketSegment)) {

            // 客户已经到达且符合 BUILDING 条件
            out.collect(order);
        }
    }

    private boolean isValidOrderDate(Order order) {

        return order.orderDate != null
                && order.orderDate.compareTo(ORDER_DATE_LIMIT) < 0;
    }
}


package com.example.operator;

import com.example.model.LineItem;
import com.example.model.Order;
import com.example.model.Q3Result;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;

public class OrderLineItemJoin
        extends KeyedCoProcessFunction<
        Long, Order, LineItem, Q3Result> {

    private static final String SHIP_DATE_LIMIT = "1995-03-15";

    // 保存当前订单
    private transient ValueState<Order> orderState;

    // 保存当前订单累计收入
    private transient ValueState<BigDecimal> revenueState;

    // 暂存尚未匹配订单的 LINEITEM
    private transient ListState<LineItem> pendingLineItems;

    @Override
    public void open(Configuration parameters) throws Exception {

        orderState = getRuntimeContext().getState(
                new ValueStateDescriptor<>(
                        "orderState",
                        Order.class
                )
        );

        revenueState = getRuntimeContext().getState(
                new ValueStateDescriptor<>(
                        "revenueState",
                        BigDecimal.class
                )
        );

        pendingLineItems = getRuntimeContext().getListState(
                new ListStateDescriptor<>(
                        "pendingLineItems",
                        LineItem.class
                )
        );
    }

    // 输入流 1：ORDERS
    @Override
    public void processElement1(
            Order order,
            Context ctx,
            Collector<Q3Result> out) throws Exception {

        orderState.update(order);

        BigDecimal currentRevenue = revenueState.value();

        if (currentRevenue == null) {
            currentRevenue = BigDecimal.ZERO;
        }

        // 处理之前暂存的 LINEITEM
        for (LineItem lineItem : pendingLineItems.get()) {

            if (isValidShipDate(lineItem)) {

                currentRevenue = addRevenue(
                        currentRevenue,
                        lineItem
                );

                revenueState.update(currentRevenue);

                out.collect(createResult(order, currentRevenue));
            }
        }

        // 已经处理完毕，清空暂存数据
        pendingLineItems.clear();
    }

    // 输入流 2：LINEITEM
    @Override
    public void processElement2(
            LineItem lineItem,
            Context ctx,
            Collector<Q3Result> out) throws Exception {

        // 发货日期过滤
        if (!isValidShipDate(lineItem)) {
            return;
        }

        Order order = orderState.value();

        if (order == null) {

            // 订单还未到达，暂存 LINEITEM
            pendingLineItems.add(lineItem);

            return;
        }

        // 订单已经存在，直接更新收入
        BigDecimal currentRevenue = revenueState.value();

        if (currentRevenue == null) {
            currentRevenue = BigDecimal.ZERO;
        }

        currentRevenue = addRevenue(
                currentRevenue,
                lineItem
        );

        revenueState.update(currentRevenue);

        out.collect(createResult(order, currentRevenue));
    }

    // 检查发货日期
    private boolean isValidShipDate(LineItem lineItem) {

        return lineItem.shipDate != null
                && lineItem.shipDate.compareTo(SHIP_DATE_LIMIT) > 0;
    }

    // 计算并累加收入
    private BigDecimal addRevenue(
            BigDecimal currentRevenue,
            LineItem lineItem) {

        BigDecimal price = BigDecimal.valueOf(
                lineItem.extendedPrice
        );

        BigDecimal discount = BigDecimal.valueOf(
                lineItem.discount
        );

        BigDecimal lineRevenue = price.multiply(
                BigDecimal.ONE.subtract(discount)
        );

        return currentRevenue.add(lineRevenue);
    }

    // 构造订单级聚合结果
    private Q3Result createResult(
            Order order,
            BigDecimal revenue) {

        return new Q3Result(
                order.orderKey,
                order.orderDate,
                order.shipPriority,
                revenue.doubleValue()
        );
    }
}

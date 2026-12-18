package com.example.model;

import java.io.Serializable;

public class Order implements Serializable {

    public long orderKey;

    public long custKey;

    public String orderDate;

    public int shipPriority;

    public Order() {
    }

    public Order(long orderKey,
                 long custKey,
                 String orderDate,
                 int shipPriority) {

        this.orderKey = orderKey;
        this.custKey = custKey;
        this.orderDate = orderDate;
        this.shipPriority = shipPriority;
    }

    @Override
    public String toString() {
        return "Order{" +
                "orderKey=" + orderKey +
                ", custKey=" + custKey +
                ", orderDate='" + orderDate + '\'' +
                ", shipPriority=" + shipPriority +
                '}';
    }
}


package com.example.model;

import java.io.Serializable;

public class Q3Result implements Serializable {

    public long orderKey;

    public String orderDate;

    public int shipPriority;

    public double revenue;

    public Q3Result() {
    }

    public Q3Result(long orderKey,
                    String orderDate,
                    int shipPriority,
                    double revenue) {

        this.orderKey = orderKey;
        this.orderDate = orderDate;
        this.shipPriority = shipPriority;
        this.revenue = revenue;
    }

    @Override
    public String toString() {
        return "Q3Result{" +
                "orderKey=" + orderKey +
                ", orderDate='" + orderDate + '\'' +
                ", shipPriority=" + shipPriority +
                ", revenue=" + revenue +
                '}';
    }
}

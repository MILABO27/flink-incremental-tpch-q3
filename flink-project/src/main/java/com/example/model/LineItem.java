
package com.example.model;

import java.io.Serializable;

public class LineItem implements Serializable {

    public long orderKey;

    public double extendedPrice;

    public double discount;

    public String shipDate;

    public LineItem() {
    }

    public LineItem(long orderKey,
                    double extendedPrice,
                    double discount,
                    String shipDate) {

        this.orderKey = orderKey;
        this.extendedPrice = extendedPrice;
        this.discount = discount;
        this.shipDate = shipDate;
    }

    @Override
    public String toString() {
        return "LineItem{" +
                "orderKey=" + orderKey +
                ", extendedPrice=" + extendedPrice +
                ", discount=" + discount +
                ", shipDate='" + shipDate + '\'' +
                '}';
    }
}

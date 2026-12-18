package com.example.model;

import java.io.Serializable;

public class Customer implements Serializable {

    public long custKey;

    public String name;

    public String marketSegment;

    public Customer() {
    }

    public Customer(long custKey, String name, String marketSegment) {
        this.custKey = custKey;
        this.name = name;
        this.marketSegment = marketSegment;
    }

    @Override
    public String toString() {
        return "Customer{" +
                "custKey=" + custKey +
                ", name='" + name + '\'' +
                ", marketSegment='" + marketSegment + '\'' +
                '}';
    }
}
package com.orderflow.inventory.domain;

/** One order line as inventory sees it: a SKU and a quantity (no prices, contracts/events.md). */
public record Item(String sku, int quantity) {}

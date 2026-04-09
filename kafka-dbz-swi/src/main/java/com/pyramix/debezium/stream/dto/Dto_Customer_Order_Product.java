package com.pyramix.debezium.stream.dto;

import lombok.Data;

@Data
public class Dto_Customer_Order_Product {

	private Long id;
	
	private int product_type;
	
	private String inventory_marking;
	
	private String inventory_code;
	
	private double thickness;
	
	private double width;
	
	private double length;
	
	private double sheet_quantity;
	
	private double weight_quantity;
	
	private double selling_price;
	
	private double selling_subtotal;
	
	private int inventory_packing;
	
	private int inventory_location;
	
}

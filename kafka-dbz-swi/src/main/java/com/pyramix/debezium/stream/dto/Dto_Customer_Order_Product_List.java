package com.pyramix.debezium.stream.dto;

import lombok.Data;

@Data
public class Dto_Customer_Order_Product_List {

	private Long customerOrderId;
	
	private CustomerOrderProductList products;
	
}

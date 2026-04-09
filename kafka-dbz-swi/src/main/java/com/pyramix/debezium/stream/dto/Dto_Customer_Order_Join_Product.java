package com.pyramix.debezium.stream.dto;

import lombok.Data;

@Data
public class Dto_Customer_Order_Join_Product {

	private Long id_customer_order;
	
	private Long id_customer_order_product;
	
	private Boolean deleted;
	
}

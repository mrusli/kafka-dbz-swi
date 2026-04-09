package com.pyramix.debezium.stream.dto;

import java.util.ArrayList;
import java.util.List;

import lombok.Data;

@Data
public class CustomerOrderProductList {

	private Long id_customerOrder;
	
	private List<Dto_Customer_Order_Product> products = new ArrayList<>();
	
}

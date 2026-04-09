package com.pyramix.debezium.stream.dto;

import java.time.LocalDate;

import com.fasterxml.jackson.annotation.JsonFormat;

import lombok.Data;

@Data
public class Dto_Customer_Order_Customer {

	private Long id;
	
	@JsonFormat(pattern = "yyy-MM-dd['Z']")
	private LocalDate order_date;
	
	private int payment_type;
	
	private double total_order;
	
	private double total_ppn;
	
	private double amount_paid;
	
	private Long customer_id_fk;
	
	private String customer_legal_name;
	
	private Long organization_id_fk;
	
	private Long organization_co_id_fk;
}

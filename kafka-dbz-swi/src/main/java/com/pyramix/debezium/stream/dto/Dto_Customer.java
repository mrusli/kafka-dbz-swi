package com.pyramix.debezium.stream.dto;

import lombok.Data;

@Data
public class Dto_Customer {

	private Long id;
	
	private int organization_type;
	
	private String organization_legal_name;
	
}

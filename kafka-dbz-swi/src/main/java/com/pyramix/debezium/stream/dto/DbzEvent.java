package com.pyramix.debezium.stream.dto;

import lombok.Data;

@Data
public class DbzEvent {
	private Payload payload;
	
	@Data
	public static class Payload {
		private Object before;
		private Object after;
		private String op;
	}
}

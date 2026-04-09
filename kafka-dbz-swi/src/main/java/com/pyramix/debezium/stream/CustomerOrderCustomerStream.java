package com.pyramix.debezium.stream;

import java.math.BigDecimal;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import com.pyramix.debezium.stream.dto.DbzEvent;
import com.pyramix.debezium.stream.dto.Dto_Customer;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order_Customer;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

@Slf4j
// @Configuration
public class CustomerOrderCustomerStream {

	private ObjectMapper objectMapper = new ObjectMapper();
	
	public static final String CUSTOMER_ORDER_TOPIC = "mysql-topic.e050_swi_core.customer_order";
	public static final String CUSTOMER_TOPIC = "mysql-topic.e050_swi_core.customer";

	// @Bean
	KStream<String, Dto_Customer_Order_Customer> build(StreamsBuilder builder) {
		KStream<String, DbzEvent> custOrderStream = builder.stream(CUSTOMER_ORDER_TOPIC);
		custOrderStream.peek((key,value) -> {
			log.info("CustomerOrder stream key[{}]", key.toString());
			log.info("CustomerOrder stream value[{}]", value.toString());
		});
		KStream<String, Dto_Customer_Order> custOrderFilteredStream = custOrderStream
				.filter((key,value) -> value != null)
				.mapValues(value -> {
					return objectMapper.convertValue(value.getPayload().getAfter(), Dto_Customer_Order.class);
				})
				.selectKey((key,customerOrder) -> customerOrder.getId().toString())
				.repartition(Repartitioned.with(Serdes.String(), new JacksonJsonSerde<>(Dto_Customer_Order.class)));
		custOrderFilteredStream.peek((key,value) -> {
			log.info("CustomerOrder filtered stream key[{}]", key.toString());
			log.info("CustomerOrder filtered stream value[{}]", value.toString());
			
			log.info("orderDate : {}", value.getOrder_date());
			log.info("totalOrder: {}", BigDecimal.valueOf(value.getTotal_order()).toPlainString());
			
		});
		
		KStream<String, DbzEvent> customerStream = builder.stream(CUSTOMER_TOPIC);
		KTable<String, Dto_Customer> customerFiltered = customerStream
				.filter((key, value) -> value != null && value.getPayload().getAfter() != null)
				.selectKey((key, value) -> {
					Dto_Customer customer = objectMapper.convertValue(value.getPayload().getAfter(),
							Dto_Customer.class);
					
					return customer.getId().toString();
				})
				.mapValues(value -> objectMapper.convertValue(value.getPayload().getAfter(), 
						Dto_Customer.class))
				.toTable(
						Materialized.<String, Dto_Customer, KeyValueStore<Bytes, byte[]>>as("customer-store-v1")
							.withKeySerde(Serdes.String())
							.withValueSerde(new JacksonJsonSerde<>(Dto_Customer.class))
						);
		customerFiltered.toStream().peek((key,value) -> {
			log.info("customer key[{}]", key.toString());
			log.info("customer value[{}]", value.toString());
		});	
		

		KStream<String, Dto_Customer_Order_Customer> customerOrder_with_Customer = custOrderFilteredStream
			.selectKey((key,customerOrder) -> { 
				Long custId = customerOrder.getCustomer_id_fk();
				if (customerOrder.getCustomer_id_fk()==null) {
					// null means customer is paying Cash (or 'Tunai')
					return Long.valueOf(135).toString();
				} else {
					return custId.toString();
				}
			})
			.leftJoin(customerFiltered, (customerOrder, customer) -> {
				String customerLegalName = null;
				Dto_Customer_Order_Customer custOrderCust = null;
				if (customer == null) {
					log.error("Join failed for CustomerOrder ID {} - no Customer found.", customerOrder.getId());
				} else {
					customerLegalName = customer.getOrganization_legal_name();
					
					custOrderCust = new Dto_Customer_Order_Customer();
					custOrderCust.setId(customerOrder.getId());
					custOrderCust.setOrder_date(customerOrder.getOrder_date());
					custOrderCust.setPayment_type(customerOrder.getPayment_type());
					custOrderCust.setTotal_order(customerOrder.getTotal_order());
					custOrderCust.setTotal_ppn(customerOrder.getTotal_ppn());
					custOrderCust.setAmount_paid(customerOrder.getAmount_paid());
					custOrderCust.setCustomer_id_fk(customerOrder.getCustomer_id_fk());
					custOrderCust.setCustomer_legal_name(customerLegalName);
					custOrderCust.setOrganization_id_fk(customerOrder.getOrganization_id_fk());
					custOrderCust.setOrganization_co_id_fk(customerOrder.getOrganization_co_id_fk());
				}
				
				return custOrderCust;
			});
		customerOrder_with_Customer.peek((key,value) -> {
			log.info("customerOrder_with_Customer key[{}]", key.toString());
			log.info("customerOrder_with_Customer value[{}]", value==null ? null : value.toString());
		});

		return customerOrder_with_Customer;
	}
}

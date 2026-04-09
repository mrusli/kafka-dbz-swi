package com.pyramix.debezium.stream;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import com.pyramix.debezium.stream.dto.CustomerOrderProductList;
import com.pyramix.debezium.stream.dto.DbzEvent;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order_Join_Product;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order_Join_Product_Product;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order_Product;
import com.pyramix.debezium.stream.dto.Dto_Customer_Order_Product_List;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Configuration
public class CustomerOrderProductStream {

	private ObjectMapper objectMapper = new ObjectMapper();
	
	private static final String CUSTOMER_ORDER_TOPIC = "mysql-topic.e050_swi_core.customer_order";
	private static final String CUSTOMER_ORDER_JOIN_CUSTOMER_ORDER_PRODUCT = "mysql-topic.e050_swi_core.customer_order_join_customer_order_product";
	private static final String CUSTOMER_ORDER_PRODUCT = "mysql-topic.e050_swi_core.customer_order_product";

	
	
	@Bean
	KStream<String, DbzEvent> buildCustomerOrderProduct(StreamsBuilder builder) {
		KStream<String, DbzEvent> custOrderProdStream = builder.stream(CUSTOMER_ORDER_PRODUCT);
		KTable<String, Dto_Customer_Order_Product> custOrderProdTableFiltered = custOrderProdStream
				.filter((key,value) -> value != null && value.getPayload().getAfter() != null)
				.selectKey((key, value) -> {
					Dto_Customer_Order_Product custOrderProduct = objectMapper.convertValue(
						value.getPayload().getAfter(), Dto_Customer_Order_Product.class);
					return custOrderProduct.getId().toString();
				})
				.mapValues(value -> objectMapper.convertValue(
					value.getPayload().getAfter(), Dto_Customer_Order_Product.class))
				.toTable(
					Materialized.<String, Dto_Customer_Order_Product, KeyValueStore<Bytes, byte[]>>
						as("customerOrderProduct-lookup-store")
							.withKeySerde(Serdes.String())
							.withValueSerde(new JacksonJsonSerde<>(Dto_Customer_Order_Product.class))
						);
		custOrderProdTableFiltered.toStream().peek((key,value) -> {
			log.info("custOrderProduct (table) key[{}]", key.toString());
			log.info("custOrderProduct (table) value[{}]", value.toString());			
		});
		
		KStream<String, DbzEvent> custOrderJoinProductStream = builder.stream(CUSTOMER_ORDER_JOIN_CUSTOMER_ORDER_PRODUCT);
		custOrderJoinProductStream.peek((key,value) -> {
			log.info("custOrder join product key[{}]", key.toString());
			log.info("custOrder join product value[{}]", value.toString());
		});
		KTable<String, Dto_Customer_Order_Join_Product> custOrderJoinProdTable = custOrderJoinProductStream
				.filter((key,value) -> value != null && value.getPayload() != null)
				.mapValues(value -> {
					boolean isDelete = value.getPayload().getAfter() == null;
					Dto_Customer_Order_Join_Product dtoJoin = isDelete
						? objectMapper.convertValue(value.getPayload().getBefore(), 
							Dto_Customer_Order_Join_Product.class)
						: objectMapper.convertValue(value.getPayload().getAfter(), 
							Dto_Customer_Order_Join_Product.class);
					
					log.info("To Delete Product ID:{} - {}", dtoJoin.getId_customer_order_product(), isDelete);

					dtoJoin.setDeleted(isDelete);
					
					return dtoJoin;
				})
				.selectKey((key, custOrderJoinProduct) -> custOrderJoinProduct.getId_customer_order_product().toString())
				.toTable(
						Materialized.<String, Dto_Customer_Order_Join_Product, KeyValueStore<Bytes, byte[]>>
							as("customerOrderJoinProduct-lookup-store")
								.withKeySerde(Serdes.String())
								.withValueSerde(new JacksonJsonSerde<>(Dto_Customer_Order_Join_Product.class))
						);
		custOrderJoinProdTable.toStream().peek((key,value) -> {
			log.info("custOrder_join_product (table) key[{}]", key.toString());
			log.info("custOrder_join_product (table) value[{}]", value.toString());			
		});
		
		
		KTable<String, Dto_Customer_Order_Join_Product_Product> custOrderProdJoinProdProd = custOrderJoinProdTable
			.join(custOrderProdTableFiltered, 
				(custOrderJoin, prodObject) -> {
					Dto_Customer_Order_Join_Product_Product joinWithProd =
							new Dto_Customer_Order_Join_Product_Product();
					joinWithProd.setId_customer_order(custOrderJoin.getId_customer_order());
					joinWithProd.setId_customer_order_product(custOrderJoin.getId_customer_order_product());
					joinWithProd.setCustomerOrderProduct(prodObject);

					log.info("Prod-Prod : {}", joinWithProd.toString());
					
					return joinWithProd;
				},
				Materialized.<String, Dto_Customer_Order_Join_Product_Product, KeyValueStore<Bytes, byte[]>>
					as("customerOrderJoin_withProduct-lookup-store")
						.withKeySerde(Serdes.String())
						.withValueSerde(new JacksonJsonSerde<>(Dto_Customer_Order_Join_Product_Product.class))
					);
		custOrderProdJoinProdProd.toStream().peek((key,value) -> {
			log.info("custOrderJoinWithProduct (table) key[{}]", key.toString());
			log.info("custOrderJoinWithProduct (table) value[{}]", value.toString());			
		});

		KTable<Long, CustomerOrderProductList> customerOrderWithProducts = custOrderProdJoinProdProd
				.groupBy(
					(key,value) -> KeyValue.pair(value.getId_customer_order(), value),
					Grouped.with(Serdes.Long(), new JacksonJsonSerde<>(Dto_Customer_Order_Join_Product_Product.class))
				)
				.aggregate(
					CustomerOrderProductList::new, 
					(customerId, newValue, aggregate) -> {
				        aggregate.setId_customerOrder(customerId);
				        Dto_Customer_Order_Product product = newValue.getCustomerOrderProduct();
				        
				        // If it's a delete event from your Debezium logic
				        if (Boolean.TRUE.equals(newValue.getDeleted())) {
				            aggregate.getProducts().removeIf(p -> p.getId().equals(product.getId()));
				        } else {
				            // Add or update: remove old version first to avoid duplicates
				            aggregate.getProducts().removeIf(p -> p.getId().equals(product.getId()));
				            aggregate.getProducts().add(product);
				        }
				        
						return aggregate;
					},
					(customerId, oldValue, aggregate) -> {
				        Dto_Customer_Order_Product product = oldValue.getCustomerOrderProduct();
				        if (product != null) {
				            aggregate.getProducts().removeIf(p -> p.getId().equals(product.getId()));
				        }
					
						return aggregate;
					},					
					Materialized.<Long, CustomerOrderProductList, KeyValueStore<Bytes, byte[]>>
						as("customerOrder-aggregated-products-store")
							.withKeySerde(Serdes.Long())
							.withValueSerde(new JacksonJsonSerde<>(CustomerOrderProductList.class))
						
				);
		customerOrderWithProducts.toStream().peek((key,value) -> {
			log.info("custOrderProductList (table) key[{}]", key.toString());
			log.info("custOrderProductList (table) value[{}]", value.toString());			
		});
		
		KStream<String, DbzEvent> custOrderStream = builder.stream(CUSTOMER_ORDER_TOPIC);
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
		});
		
		KStream<Long, Dto_Customer_Order_Product_List> customerOrderProductListStream = custOrderFilteredStream
				.selectKey((key,customerOrder) -> customerOrder.getId())
				.leftJoin(customerOrderWithProducts, (customerOrder, customerOrderAndProd) -> {
					Dto_Customer_Order_Product_List dto = new Dto_Customer_Order_Product_List();
					dto.setCustomerOrderId(customerOrder.getId());
					dto.setProducts(customerOrderAndProd);
					return dto;
				}, Joined.with(Serdes.Long(), 
						new JacksonJsonSerde<>(Dto_Customer_Order.class), 
						new JacksonJsonSerde<>(CustomerOrderProductList.class))
				);
			customerOrderProductListStream.peek((key,value) -> {
				log.info("custOrderProductList (stream) key[{}]", key.toString());
				log.info("custOrderProductList (stream) value[{}]", value.toString());			
			});
		
		Serde<Dto_Customer_Order_Product_List> customerOrderProductSerde =
				new JacksonJsonSerde<>(Dto_Customer_Order_Product_List.class);
		customerOrderProductListStream
			.selectKey((key,value) -> key.toString())
			.to("customer_order_product_list_topic_02", Produced.with(Serdes.String(), customerOrderProductSerde));
		
		return custOrderProdStream;
	}
	
}

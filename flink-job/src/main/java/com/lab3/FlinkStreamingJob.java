package com.lab3;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.sql.*;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

public class FlinkStreamingJob {

    private static final ObjectMapper mapper = new ObjectMapper();
    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ofPattern("M/d/yyyy");

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics("sales_data")
                .setGroupId("flink-consumer-final")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(new SimpleStringSchema()))
                .build();

        DataStream<String> rawStream = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");
        rawStream.flatMap(new DimensionEnricher()).name("enrich-and-sink");

        env.execute("Flink Streaming Lab3 Final");
    }

    public static class DimensionEnricher extends RichFlatMapFunction<String, String> {

        private transient Connection connection;

        private transient Map<String, Integer> countryCache;
        private transient Map<String, Integer> petTypeCache;
        private transient Map<String, Integer> categoryCache;
        private transient Map<String, Integer> cityCache;
        private transient Map<Integer, Integer> customerCache;
        private transient Map<Integer, Integer> sellerCache;
        private transient Map<String, Integer> supplierCache;
        private transient Map<String, Integer> storeCache;

        @Override
        public void open(Configuration parameters) throws Exception {
            String dbUrl = "jdbc:postgresql://postgres:5432/flinkdb";
            String dbUser = "flinkuser";
            String dbPass = "flinkpass";
            connection = DriverManager.getConnection(dbUrl, dbUser, dbPass);
            connection.setAutoCommit(true);

            countryCache = new HashMap<>();
            petTypeCache = new HashMap<>();
            categoryCache = new HashMap<>();
            cityCache = new HashMap<>();
            customerCache = new HashMap<>();
            sellerCache = new HashMap<>();
            supplierCache = new HashMap<>();
            storeCache = new HashMap<>();

            loadCountries();
            loadPetTypes();
            loadCategories();
            loadCities();
        }

        private void loadCountries() throws SQLException {
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery("SELECT country_id, country_name FROM dim_country")) {
                while (rs.next()) countryCache.put(rs.getString("country_name"), rs.getInt("country_id"));
            }
        }
        private void loadPetTypes() throws SQLException {
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery("SELECT pet_type_id, pet_type_name FROM dim_pet_type")) {
                while (rs.next()) petTypeCache.put(rs.getString("pet_type_name"), rs.getInt("pet_type_id"));
            }
        }
        private void loadCategories() throws SQLException {
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery("SELECT category_id, product_category, pet_category FROM dim_category")) {
                while (rs.next()) {
                    String key = rs.getString("product_category") + "|" + rs.getString("pet_category");
                    categoryCache.put(key, rs.getInt("category_id"));
                }
            }
        }
        private void loadCities() throws SQLException {
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery(
                     "SELECT c.city_id, c.city_name, co.country_name " +
                     "FROM dim_city c JOIN dim_country co ON c.country_id = co.country_id")) {
                while (rs.next()) {
                    String key = rs.getString("city_name") + "|" + rs.getString("country_name");
                    cityCache.put(key, rs.getInt("city_id"));
                }
            }
        }

        private int getOrCreateCountry(String countryName) throws SQLException {
            if (countryName == null || countryName.isEmpty()) return -1;
            Integer id = countryCache.get(countryName);
            if (id == null) {
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO dim_country (country_name) VALUES (?) ON CONFLICT (country_name) DO UPDATE SET country_name = EXCLUDED.country_name RETURNING country_id")) {
                    ps.setString(1, countryName);
                    ResultSet rs = ps.executeQuery();
                    if (rs.next()) id = rs.getInt(1);
                }
                countryCache.put(countryName, id);
            }
            return id;
        }

        private int getOrCreateCity(String cityName, String countryName) throws SQLException {
            if (cityName == null || cityName.isEmpty()) return -1;
            int countryId = getOrCreateCountry(countryName);
            String key = cityName + "|" + countryName;
            Integer cityId = cityCache.get(key);
            if (cityId == null) {
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO dim_city (city_name, country_id) VALUES (?, ?) ON CONFLICT (city_name, country_id) DO NOTHING RETURNING city_id")) {
                    ps.setString(1, cityName);
                    ps.setInt(2, countryId);
                    ResultSet rs = ps.executeQuery();
                    if (rs.next()) cityId = rs.getInt(1);
                    else {
                        PreparedStatement ps2 = connection.prepareStatement(
                                "SELECT city_id FROM dim_city WHERE city_name=? AND country_id=?");
                        ps2.setString(1, cityName);
                        ps2.setInt(2, countryId);
                        ResultSet rs2 = ps2.executeQuery();
                        if (rs2.next()) cityId = rs2.getInt(1);
                    }
                }
                cityCache.put(key, cityId);
            }
            return cityId;
        }

        private int getOrCreatePetType(String petType) throws SQLException {
            if (petType == null) return -1;
            Integer id = petTypeCache.get(petType);
            if (id == null) {
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO dim_pet_type (pet_type_name) VALUES (?) ON CONFLICT (pet_type_name) DO NOTHING RETURNING pet_type_id")) {
                    ps.setString(1, petType);
                    ResultSet rs = ps.executeQuery();
                    if (rs.next()) id = rs.getInt(1);
                    else {
                        PreparedStatement ps2 = connection.prepareStatement(
                                "SELECT pet_type_id FROM dim_pet_type WHERE pet_type_name=?");
                        ps2.setString(1, petType);
                        ResultSet rs2 = ps2.executeQuery();
                        if (rs2.next()) id = rs2.getInt(1);
                    }
                }
                petTypeCache.put(petType, id);
            }
            return id;
        }

        private int getOrCreateCategory(String productCat, String petCat) throws SQLException {
            String key = productCat + "|" + petCat;
            Integer id = categoryCache.get(key);
            if (id == null) {
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO dim_category (product_category, pet_category) VALUES (?, ?) ON CONFLICT (product_category, pet_category) DO NOTHING RETURNING category_id")) {
                    ps.setString(1, productCat);
                    ps.setString(2, petCat);
                    ResultSet rs = ps.executeQuery();
                    if (rs.next()) id = rs.getInt(1);
                    else {
                        PreparedStatement ps2 = connection.prepareStatement(
                                "SELECT category_id FROM dim_category WHERE product_category=? AND pet_category=?");
                        ps2.setString(1, productCat);
                        ps2.setString(2, petCat);
                        ResultSet rs2 = ps2.executeQuery();
                        if (rs2.next()) id = rs2.getInt(1);
                    }
                }
                categoryCache.put(key, id);
            }
            return id;
        }

        private int getOrCreateCustomer(int customerId, JsonNode json) throws SQLException {
            if (customerCache.containsKey(customerId)) return customerId;
            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO dim_customer (customer_id, first_name, last_name, age, email, postal_code, pet_name, pet_breed, country_id, pet_type_id) VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT (customer_id) DO NOTHING")) {
                ps.setInt(1, customerId);
                ps.setString(2, json.get("customer_first_name").asText());
                ps.setString(3, json.get("customer_last_name").asText());
                ps.setInt(4, json.get("customer_age").asInt());
                ps.setString(5, json.get("customer_email").asText());
                ps.setString(6, json.get("customer_postal_code").asText(""));
                ps.setString(7, json.get("customer_pet_name").asText());
                ps.setString(8, json.get("customer_pet_breed").asText());
                ps.setInt(9, getOrCreateCountry(json.get("customer_country").asText("")));
                ps.setInt(10, getOrCreatePetType(json.get("customer_pet_type").asText("")));
                ps.executeUpdate();
            }
            customerCache.put(customerId, customerId);
            return customerId;
        }

        private int getOrCreateSeller(int sellerId, JsonNode json) throws SQLException {
            if (sellerCache.containsKey(sellerId)) return sellerId;
            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO dim_seller (seller_id, first_name, last_name, email, postal_code, country_id) VALUES (?,?,?,?,?,?) ON CONFLICT (seller_id) DO NOTHING")) {
                ps.setInt(1, sellerId);
                ps.setString(2, json.get("seller_first_name").asText());
                ps.setString(3, json.get("seller_last_name").asText());
                ps.setString(4, json.get("seller_email").asText());
                ps.setString(5, json.get("seller_postal_code").asText(""));
                ps.setInt(6, getOrCreateCountry(json.get("seller_country").asText("")));
                ps.executeUpdate();
            }
            sellerCache.put(sellerId, sellerId);
            return sellerId;
        }

        private int getOrCreateSupplier(JsonNode json) throws SQLException {
            String name = json.get("supplier_name").asText();
            String contact = json.get("supplier_contact").asText();
            String email = json.get("supplier_email").asText();
            String phone = json.get("supplier_phone").asText();
            String address = json.get("supplier_address").asText();
            String key = name + "|" + contact + "|" + email + "|" + phone + "|" + address;
            Integer id = supplierCache.get(key);
            if (id != null) return id;

            try (PreparedStatement ps = connection.prepareStatement(
                    "SELECT supplier_id FROM dim_supplier WHERE name=? AND contact=? AND email=? AND phone=? AND address=?")) {
                ps.setString(1, name);
                ps.setString(2, contact);
                ps.setString(3, email);
                ps.setString(4, phone);
                ps.setString(5, address);
                ResultSet rs = ps.executeQuery();
                if (rs.next()) {
                    id = rs.getInt("supplier_id");
                    supplierCache.put(key, id);
                    return id;
                }
            }

            int cityId = getOrCreateCity(json.get("supplier_city").asText(""), json.get("supplier_country").asText(""));
            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO dim_supplier (name, contact, email, phone, address, city_id) VALUES (?,?,?,?,?,?) RETURNING supplier_id")) {
                ps.setString(1, name);
                ps.setString(2, contact);
                ps.setString(3, email);
                ps.setString(4, phone);
                ps.setString(5, address);
                if (cityId > 0) ps.setInt(6, cityId); else ps.setNull(6, Types.INTEGER);
                ResultSet rs = ps.executeQuery();
                if (rs.next()) id = rs.getInt(1);
            }
            supplierCache.put(key, id);
            return id;
        }

        private int getOrCreateStore(JsonNode json) throws SQLException {
            String name = json.get("store_name").asText();
            String location = json.get("store_location").asText("");
            String state = json.get("store_state").asText("");
            String phone = json.get("store_phone").asText();
            String email = json.get("store_email").asText();
            String key = name + "|" + location + "|" + state + "|" + phone + "|" + email;
            Integer id = storeCache.get(key);
            if (id != null) return id;

            try (PreparedStatement ps = connection.prepareStatement(
                    "SELECT store_id FROM dim_store WHERE name=? AND location=? AND state=? AND phone=? AND email=?")) {
                ps.setString(1, name);
                ps.setString(2, location);
                ps.setString(3, state);
                ps.setString(4, phone);
                ps.setString(5, email);
                ResultSet rs = ps.executeQuery();
                if (rs.next()) {
                    id = rs.getInt("store_id");
                    storeCache.put(key, id);
                    return id;
                }
            }

            int cityId = getOrCreateCity(json.get("store_city").asText(""), json.get("store_country").asText(""));
            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO dim_store (name, location, state, phone, email, city_id) VALUES (?,?,?,?,?,?) RETURNING store_id")) {
                ps.setString(1, name);
                ps.setString(2, location);
                ps.setString(3, state);
                ps.setString(4, phone);
                ps.setString(5, email);
                if (cityId > 0) ps.setInt(6, cityId); else ps.setNull(6, Types.INTEGER);
                ResultSet rs = ps.executeQuery();
                if (rs.next()) id = rs.getInt(1);
            }
            storeCache.put(key, id);
            return id;
        }

        private int getOrCreateProduct(int productId, JsonNode json) throws SQLException {
            try (PreparedStatement check = connection.prepareStatement("SELECT 1 FROM dim_product WHERE product_id=?")) {
                check.setInt(1, productId);
                if (check.executeQuery().next()) return productId;
            }
            int catId = getOrCreateCategory(json.get("product_category").asText(""), json.get("pet_category").asText(""));
            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO dim_product (product_id, name, category_id, price, weight, color, size, brand, material, description, rating, reviews, release_date, expiry_date) " +
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (product_id) DO NOTHING")) {
                ps.setInt(1, productId);
                ps.setString(2, json.get("product_name").asText());
                if (catId > 0) ps.setInt(3, catId); else ps.setNull(3, Types.INTEGER);
                ps.setBigDecimal(4, new BigDecimal(json.get("product_price").asText()));
                ps.setBigDecimal(5, new BigDecimal(json.get("product_weight").asText()));
                ps.setString(6, json.get("product_color").asText(""));
                ps.setString(7, json.get("product_size").asText(""));
                ps.setString(8, json.get("product_brand").asText(""));
                ps.setString(9, json.get("product_material").asText(""));
                ps.setString(10, json.get("product_description").asText(""));
                ps.setBigDecimal(11, new BigDecimal(json.get("product_rating").asText()));
                ps.setInt(12, json.get("product_reviews").asInt());
                ps.setDate(13, parseDate(json.get("product_release_date").asText("")));
                ps.setDate(14, parseDate(json.get("product_expiry_date").asText("")));
                ps.executeUpdate();
            }
            return productId;
        }

        private Date parseDate(String dateStr) {
            if (dateStr == null || dateStr.isEmpty()) return null;
            try {
                return Date.valueOf(LocalDate.parse(dateStr, DATE_FMT));
            } catch (Exception e) {
                return null;
            }
        }

        @Override
        public void flatMap(String value, Collector<String> out) throws Exception {
            JsonNode json = mapper.readTree(value);

            int customerId = json.get("sale_customer_id").asInt();
            int sellerId = json.get("sale_seller_id").asInt();
            int productId = json.get("sale_product_id").asInt();

            getOrCreateCustomer(customerId, json);
            getOrCreateSeller(sellerId, json);
            int supplierId = getOrCreateSupplier(json);
            int storeId = getOrCreateStore(json);
            getOrCreateProduct(productId, json);

            try (PreparedStatement psFact = connection.prepareStatement(
                    "INSERT INTO sales_fact (sale_date, customer_id, seller_id, supplier_id, store_id, product_id, quantity, total_price) VALUES (?,?,?,?,?,?,?,?)")) {
                psFact.setDate(1, parseDate(json.get("sale_date").asText()));
                psFact.setInt(2, customerId);
                psFact.setInt(3, sellerId);
                if (supplierId > 0) psFact.setInt(4, supplierId); else psFact.setNull(4, Types.INTEGER);
                if (storeId > 0) psFact.setInt(5, storeId); else psFact.setNull(5, Types.INTEGER);
                psFact.setInt(6, productId);
                psFact.setInt(7, json.get("sale_quantity").asInt());
                psFact.setBigDecimal(8, new BigDecimal(json.get("sale_total_price").asText()));
                psFact.executeUpdate();
            }
        }

        @Override
        public void close() throws Exception {
            if (connection != null) connection.close();
        }
    }
}
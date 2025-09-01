create table LOG_time( 
    id int primary key auto_increment,
    database_update_time datetime unique
);

create index index_LOG_time on LOG_time(database_update_time);

CREATE TABLE categories (
 category_id INT,
 name VARCHAR(100),
 database_update_time datetime,
 PRIMARY KEY (category_id, database_update_time)
);

CREATE TABLE brands (
 brand_id INT,
 name VARCHAR(100),
 database_update_time datetime,
 PRIMARY KEY (brand_id, database_update_time)
);

CREATE TABLE suppliers (
 supplier_id INT,
 name VARCHAR(100),
 contact_info VARCHAR(100),
 database_update_time datetime,
 PRIMARY KEY (supplier_id, database_update_time)
);

CREATE TABLE loyalty_programs (
 loyalty_program_id INT,
 name VARCHAR(100),
 points_per_dollar INT,
 database_update_time datetime,
 PRIMARY KEY (loyalty_program_id, database_update_time)
);

CREATE TABLE stores (
 store_id INT,
 name VARCHAR(100),
 location VARCHAR(100),
 manager_id INT,
 database_update_time datetime,
 PRIMARY KEY (store_id, database_update_time)
);

CREATE TABLE payments (
 payment_id INT,
 method VARCHAR(50),
 status VARCHAR(50),
 paid_at DATE,
 database_update_time datetime,
 PRIMARY KEY (payment_id, database_update_time)
);

CREATE TABLE promotions (
 promotion_id INT,
 name VARCHAR(100),
 start_date DATE,
 end_date DATE,
 database_update_time datetime,
 PRIMARY KEY (promotion_id, database_update_time)
);

CREATE TABLE campaigns (
 campaign_id INT,
 name VARCHAR(100),
 budget DECIMAL(10,2),
 start_date DATE,
 end_date DATE,
 database_update_time datetime,
 PRIMARY KEY (campaign_id, database_update_time)
);

CREATE TABLE customers (
 customer_id INT,
 name VARCHAR(100),
 email VARCHAR(100),
 phone VARCHAR(20),
 loyalty_program_id INT,
 created_at DATE,
 database_update_time datetime,
 PRIMARY KEY (customer_id, database_update_time),
 FOREIGN KEY (loyalty_program_id) REFERENCES loyalty_programs(loyalty_program_id)
);

CREATE TABLE employees (
 employee_id INT,
 name VARCHAR(100),
 role VARCHAR(50),
 store_id INT,
 database_update_time datetime,
 PRIMARY KEY (employee_id, database_update_time),
 FOREIGN KEY (store_id) REFERENCES stores(store_id)
);

CREATE TABLE products (
 product_id INT,
 name VARCHAR(100),
 category_id INT,
 brand_id INT,
 supplier_id INT,
 price DECIMAL(10,2),
 created_at DATE,
 season VARCHAR(20),
 database_update_time datetime,
 PRIMARY KEY (product_id, database_update_time),
 FOREIGN KEY (category_id) REFERENCES categories(category_id),
 FOREIGN KEY (brand_id) REFERENCES brands(brand_id),
 FOREIGN KEY (supplier_id) REFERENCES suppliers(supplier_id)
);

CREATE TABLE sales_transactions (
 transaction_id INT,
 customer_id INT,
 store_id INT,
 employee_id INT,
 transaction_date DATE,
 total_amount DECIMAL(10,2),
 payment_id INT,
 database_update_time datetime,
 PRIMARY KEY (transaction_id, database_update_time),
 FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
 FOREIGN KEY (store_id) REFERENCES stores(store_id),
 FOREIGN KEY (employee_id) REFERENCES employees(employee_id),
 FOREIGN KEY (payment_id) REFERENCES payments(payment_id)
);

CREATE TABLE sales_items (
 item_id INT,
 transaction_id INT,
 product_id INT,
 quantity INT,
 unit_price DECIMAL(10,2),
 discount DECIMAL(10,2),
 tax DECIMAL(10,2),
 database_update_time datetime,
 PRIMARY KEY (item_id, database_update_time),
 FOREIGN KEY (transaction_id) REFERENCES sales_transactions(transaction_id),
 FOREIGN KEY (product_id) REFERENCES products(product_id)
);

CREATE TABLE inventory (
 inventory_id INT,
 store_id INT,
 product_id INT,
 quantity INT,
 last_updated DATE,
 database_update_time datetime,
 PRIMARY KEY (inventory_id, database_update_time),
 FOREIGN KEY (store_id) REFERENCES stores(store_id),
 FOREIGN KEY (product_id) REFERENCES products(product_id)
);

CREATE TABLE stock_movements (
 movement_id INT,
 product_id INT,
 store_id INT,
 movement_type VARCHAR(20),
 quantity INT,
 movement_date DATE,
 database_update_time datetime,
 PRIMARY KEY (movement_id, database_update_time),
 FOREIGN KEY (product_id) REFERENCES products(product_id),
 FOREIGN KEY (store_id) REFERENCES stores(store_id)
);

CREATE TABLE purchase_orders (
 order_id INT,
 supplier_id INT,
 order_date DATE,
 status VARCHAR(50),
 database_update_time datetime,
 PRIMARY KEY (order_id, database_update_time),
 FOREIGN KEY (supplier_id) REFERENCES suppliers(supplier_id)
);

CREATE TABLE shipments (
 shipment_id INT,
 order_id INT,
 store_id INT,
 shipped_date DATE,
 received_date DATE,
 database_update_time datetime,
 PRIMARY KEY (shipment_id, database_update_time),
 FOREIGN KEY (order_id) REFERENCES purchase_orders(order_id),
 FOREIGN KEY (store_id) REFERENCES stores(store_id)
);

CREATE TABLE returns (
 return_id INT,
 item_id INT,
 reason VARCHAR(100),
 return_date DATE,
 database_update_time datetime,
 PRIMARY KEY (return_id, database_update_time),
 FOREIGN KEY (item_id) REFERENCES sales_items(item_id)
);

CREATE TABLE customer_feedback (
 feedback_id INT,
 customer_id INT,
 store_id INT,
 product_id INT,
 rating VARCHAR(10),
 comments VARCHAR(255),
 feedback_date DATE,
 database_update_time datetime,
 PRIMARY KEY (feedback_id, database_update_time),
 FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
 FOREIGN KEY (store_id) REFERENCES stores(store_id),
 FOREIGN KEY (product_id) REFERENCES products(product_id)
);

CREATE TABLE store_visits (
 visit_id INT,
 customer_id INT,
 store_id INT,
 visit_date DATE,
 database_update_time datetime,
 PRIMARY KEY (visit_id, database_update_time),
 FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
 FOREIGN KEY (store_id) REFERENCES stores(store_id)
);

CREATE TABLE pricing_history (
 history_id INT,
 product_id INT,
 price DECIMAL(10,2),
 effective_date DATE,
 database_update_time datetime,
 PRIMARY KEY (history_id, database_update_time),
 FOREIGN KEY (product_id) REFERENCES products(product_id)
);

CREATE TABLE discount_rules (
 rule_id INT,
 product_id INT,
 discount_type VARCHAR(50),
 value DECIMAL(10,2),
 valid_from DATE,
 valid_to DATE,
 database_update_time datetime,
 PRIMARY KEY (rule_id, database_update_time),
 FOREIGN KEY (product_id) REFERENCES products(product_id)
);

CREATE TABLE tax_rules (
 tax_id INT,
 product_id INT,
 tax_rate VARCHAR(10),
 region VARCHAR(50),
 database_update_time datetime,
 PRIMARY KEY (tax_id, database_update_time),
 FOREIGN KEY (product_id) REFERENCES products(product_id)
);






-- -- 1. Base tables (no foreign keys)

-- create table LOG_time( 
--     id int primary key auto_increment,
--     database_update_time datetime unique
-- );

-- create index index_LOG_time on LOG_time(database_update_time);



-- CREATE TABLE categories (
--  category_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );



-- CREATE TABLE brands (
--  brand_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- CREATE TABLE suppliers (
--  supplier_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  contact_info VARCHAR(100),
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- CREATE TABLE loyalty_programs (
--  loyalty_program_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  points_per_dollar INT,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- CREATE TABLE stores (
--  store_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  location VARCHAR(100),
--  manager_id INT,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- CREATE TABLE payments (
--  payment_id INT PRIMARY KEY,
--  method VARCHAR(50),
--  status VARCHAR(50),
--  paid_at DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- CREATE TABLE promotions (
--  promotion_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  start_date DATE,
--  end_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- CREATE TABLE campaigns (
--  campaign_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  budget DECIMAL(10,2),
--  start_date DATE,
--  end_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time)
-- );

-- -- 2. Dependent tables
-- CREATE TABLE customers (
--  customer_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  email VARCHAR(100),
--  phone VARCHAR(20),
--  loyalty_program_id INT,
-- --  gender VARCHAR(10),
-- --  age INT,
--  created_at DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (loyalty_program_id) REFERENCES loyalty_programs(loyalty_program_id)
-- );

-- CREATE TABLE employees (
--  employee_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  role VARCHAR(50),
--  store_id INT,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id)
-- );

-- CREATE TABLE products (
--  product_id INT PRIMARY KEY,
--  name VARCHAR(100),
--  category_id INT,
--  brand_id INT,
--  supplier_id INT,
--  price DECIMAL(10,2),
--  created_at DATE,
--  season VARCHAR(20),
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (category_id) REFERENCES categories(category_id),
--  FOREIGN KEY (brand_id) REFERENCES brands(brand_id),
--  FOREIGN KEY (supplier_id) REFERENCES suppliers(supplier_id)
-- );

-- CREATE TABLE sales_transactions (
--  transaction_id INT PRIMARY KEY,
--  customer_id INT,
--  store_id INT,
--  employee_id INT,
--  transaction_date DATE,
--  total_amount DECIMAL(10,2),
--  payment_id INT,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id),
--  FOREIGN KEY (employee_id) REFERENCES employees(employee_id),
--  FOREIGN KEY (payment_id) REFERENCES payments(payment_id)
-- );

-- CREATE TABLE sales_items (
--  item_id INT PRIMARY KEY,
--  transaction_id INT,
--  product_id INT,
--  quantity INT,
--  unit_price DECIMAL(10,2),
--  discount DECIMAL(10,2),
--  tax DECIMAL(10,2),
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (transaction_id) REFERENCES sales_transactions(transaction_id),
--  FOREIGN KEY (product_id) REFERENCES products(product_id)
-- );

-- CREATE TABLE inventory (
--  inventory_id INT PRIMARY KEY,
--  store_id INT,
--  product_id INT,
--  quantity INT,
--  last_updated DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id),
--  FOREIGN KEY (product_id) REFERENCES products(product_id)
-- );

-- CREATE TABLE stock_movements (
--  movement_id INT PRIMARY KEY,
--  product_id INT,
--  store_id INT,
--  movement_type VARCHAR(20),
--  quantity INT,
--  movement_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (product_id) REFERENCES products(product_id),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id)
-- );

-- CREATE TABLE purchase_orders (
--  order_id INT PRIMARY KEY,
--  supplier_id INT,
--  order_date DATE,
--  status VARCHAR(50),
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (supplier_id) REFERENCES suppliers(supplier_id)
-- );

-- CREATE TABLE shipments (
--  shipment_id INT PRIMARY KEY,
--  order_id INT,
--  store_id INT,
--  shipped_date DATE,
--  received_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (order_id) REFERENCES purchase_orders(order_id),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id)
-- );

-- CREATE TABLE returns (
--  return_id INT PRIMARY KEY,
--  item_id INT,
--  reason VARCHAR(100),
--  return_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (item_id) REFERENCES sales_items(item_id)
-- );

-- CREATE TABLE customer_feedback (
--  feedback_id INT PRIMARY KEY,
--  customer_id INT,
--  store_id INT,
--  product_id INT,
--  rating VARCHAR(10),
--  comments VARCHAR(255),
--  feedback_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id),
--  FOREIGN KEY (product_id) REFERENCES products(product_id)
-- );

-- CREATE TABLE store_visits (
--  visit_id INT PRIMARY KEY,
--  customer_id INT,
--  store_id INT,
--  visit_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
--  FOREIGN KEY (store_id) REFERENCES stores(store_id)
-- );

-- CREATE TABLE pricing_history (
--  history_id INT PRIMARY KEY,
--  product_id INT,
--  price DECIMAL(10,2),
--  effective_date DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (product_id) REFERENCES products(product_id)
-- );

-- CREATE TABLE discount_rules (
--  rule_id INT PRIMARY KEY,
--  product_id INT,
--  discount_type VARCHAR(50),
--  value DECIMAL(10,2),
--  valid_from DATE,
--  valid_to DATE,
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (product_id) REFERENCES products(product_id)
-- );

-- CREATE TABLE tax_rules (
--  tax_id INT PRIMARY KEY,
--  product_id INT,
--  tax_rate VARCHAR(10),
--  region VARCHAR(50),
--   database_update_time datetime,
--  FOREIGN KEY (database_update_time) REFERENCES LOG_time(database_update_time),
--  FOREIGN KEY (product_id) REFERENCES products(product_id)
-- );




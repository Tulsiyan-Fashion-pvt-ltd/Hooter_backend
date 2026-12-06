DROP TABLE shopify_product_mapping;

CREATE TABLE shopify_listing(
product_id BIGINT UNSIGNED PRIMARY KEY,
usku_id VARCHAR(64) NOT NULL,
store_id INT NOT NULL,
synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
FOREIGN KEY(usku_id) references usku_record(usku_id),
FOREIGN KEY(store_id) references shopify_stores(store_id),
UNIQUE(product_id, usku_id)
);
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


CREATE TABLE shopify_product_variants (
    variant_id  BIGINT(20) UNSIGNED PRIMARY KEY,
    usku_id     VARCHAR(64) NOT NULL,
    product_id  BIGINT(20) UNSIGNED NOT NULL,
    synced_at   TIMESTAMP,

    CONSTRAINT uq_product_usku UNIQUE (product_id, usku_id),

    CONSTRAINT fk_variants_usku
        FOREIGN KEY (usku_id) REFERENCES usku_record(usku_id),

    CONSTRAINT fk_variants_product
        FOREIGN KEY (product_id) REFERENCES shopify_listing(product_id)
)ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
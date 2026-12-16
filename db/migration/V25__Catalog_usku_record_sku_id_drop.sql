ALTER TABLE usku_record
    DROP COLUMN sku_id,
    ADD COLUMN brand_name VARCHAR(128) NOT NULL
        AFTER brand_id;


ALTER TABLE catalog
    ADD UNIQUE KEY(brand_id, sku_id);



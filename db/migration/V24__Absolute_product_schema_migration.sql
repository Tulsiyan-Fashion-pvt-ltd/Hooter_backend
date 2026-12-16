DROP TABLE hsin_record;



ALTER TABLE catalog
    DROP COLUMN brand_name,
    DROP PRIMARY KEY,
    ADD COLUMN brand_id varchar(36) not null
        AFTER usku_id,
    ADD COLUMN sku_id VARCHAR(100) NOT NULL
        AFTER brand_id,
    ADD COLUMN variant_id BIGINT PRIMARY KEY AUTO_INCREMENT FIRST;



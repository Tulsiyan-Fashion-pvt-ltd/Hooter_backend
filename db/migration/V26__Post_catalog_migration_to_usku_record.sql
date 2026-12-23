ALTER TABLE usku_record
    MODIFY COLUMN
        price DECIMAL(10,2) NOT NULL
    ;

ALTER TABLE usku_record
    DROP COLUMN brand_name,
    DROP COLUMN type_id,
    DROP COLUMN type_name,
    ADD FOREIGN KEY(product_id) REFERENCES catalog_products(product_id);

DROP TABLE catalog;
DROP TABLE product_variants;
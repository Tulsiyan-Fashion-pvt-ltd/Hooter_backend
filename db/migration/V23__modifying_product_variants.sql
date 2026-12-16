ALTER TABLE product_variants
    MODIFY COLUMN id INT UNSIGNED,
    DROP INDEX `usku_id`,
    RENAME COLUMN variant_id TO product_id;


ALTER TABLE product_variants
    MODIFY COLUMN product_id VARCHAR(38) NOT NULL,
    ADD UNIQUE KEY `uq_product_usku` (`product_id`, `usku_id`);
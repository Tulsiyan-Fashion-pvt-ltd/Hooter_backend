DROP TABLE hsin_record;


CREATE TABLE catalog_products(
    product_id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    brand_id VARCHAR(36) NOT NULL,    
    product_title VARCHAR(255) NOT NULL,
    product_desc VARCHAR(1000) NOT NULL,
    brand_name VARCHAR(128) NOT NULL,
    type_id VARCHAR(64) NOT NULL,
    type_name VARCHAR(100) NOT NULL,
    `status` ENUM('Active', 'Inactive') NOT NULL DEFAULT 'Inactive', 
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()
        ON UPDATE CURRENT_TIMESTAMP(),

    FOREIGN KEY(brand_id) REFERENCES brand(brand_id)
);


-- Trigger for the catalog brand_name
CREATE TRIGGER brand_name_autofill
BEFORE INSERT 
ON catalog_products
FOR EACH ROW
BEGIN
    IF NEW.brand_name IS NULL THEN
        SET NEW.brand_name = (
            SELECT brand_name
            FROM brand
            WHERE brand_id=NEW.brand_id
        );
    END IF;
END;



CREATE TABLE usku_codes(
    usku_id VARCHAR(64) PRIMARY KEY,
    ean VARCHAR(13),
    hsn VARCHAR(8),
    gtin VARCHAR(14),
    upc VARCHAR(12),
    isbn VARCHAR(13),

    FOREIGN KEY(usku_id) REFERENCES usku_record(usku_id) ON DELETE CASCADE
);
    

-- ALTER TABLE catalog
--     DROP COLUMN brand_name;


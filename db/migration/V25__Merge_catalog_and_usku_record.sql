ALTER TABLE usku_record
    ADD COLUMN product_id BIGINT UNSIGNED  NOT NULL
        AFTER usku_id,
    ADD COLUMN product_title
        VARCHAR(255),
    ADD COLUMN product_desc
        VARCHAR(1000),
    ADD COLUMN price
        DECIMAL(10,2),
    ADD COLUMN compared_price
        DECIMAL(10,2),
    ADD COLUMN purchasing_cost 
        DECIMAL (10, 2),
    ADD COLUMN vendor
        VARCHAR(255),
    ADD COLUMN tags
        VARCHAR(500),
    ADD COLUMN updated_at
        TIMESTAMP NOT NULL 
        DEFAULT CURRENT_TIMESTAMP()
        ON UPDATE CURRENT_TIMESTAMP()
        AFTER created_at,
    MODIFY COLUMN `status` ENUM('Pending', 'Completed') NOT NULL 
        DEFAULT 'Pending'
    ;
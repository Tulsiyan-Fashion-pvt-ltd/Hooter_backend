CREATE TRIGGER delete_product
AFTER DELETE
ON usku_record
FOR EACH ROW
BEGIN
    IF NOT EXISTS(
        SELECT 1
        FROM usku_record
        WHERE product_id=OLD.product_id
    ) THEN
        DELETE FROM catalog_products
        WHERE product_id=OLD.product_id;
    END IF;
END;
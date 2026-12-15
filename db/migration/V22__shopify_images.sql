ALTER TABLE image_urls
    DROP CONSTRAINT image_urls_ibfk_1;


ALTER TABLE product_images
    MODIFY COLUMN id INT UNSIGNED AUTO_INCREMENT;



ALTER TABLE image_urls
    MODIFY image_id INT UNSIGNED AUTO_INCREMENT;


ALTER TABLE image_urls
    ADD CONSTRAINT image_urls_ibfk_1 FOREIGN KEY(image_id) REFERENCES product_images(id) ON DELETE CASCADE;



CREATE TABLE shopify_variant_images(
    variant_id BIGINT(20) UNSIGNED PRIMARY KEY,
    image_id INT UNSIGNED NOT NULL,
    shopify_image_id BIGINT(20) UNSIGNED NOT NULL,
    synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),

    FOREIGN KEY(variant_id) REFERENCES shopify_product_variants(variant_id) ON DELETE CASCADE,
    FOREIGN KEY(image_id) REFERENCES product_images(id)
)
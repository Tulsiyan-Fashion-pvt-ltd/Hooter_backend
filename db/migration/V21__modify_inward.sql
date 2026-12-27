DROP TABLE IF EXISTS grn;
DROP TABLE IF EXISTS shipment;
DROP TABLE IF EXISTS consignment_items;
DROP TABLE IF EXISTS consignment;


CREATE TABLE consignment (
    consignment_id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    brand_id VARCHAR(36) NOT NULL,
    supplier_id INT NOT NULL,
    warehouse_id INT NOT NULL,
    po VARCHAR(64),
    consignment_status ENUM('Pending', 'Created', 'Inward pending', 'Inward completed', 'Cancelled') NOT NULL DEFAULT 'Pending',
    tracking_no VARCHAR(64) DEFAULT NULL,
    arrival_date DATE NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,

    UNIQUE KEY unique_brand_tracking (brand_id, tracking_no),

    CONSTRAINT consignment_ibfk_1 FOREIGN KEY (brand_id) REFERENCES brand(brand_id) ON DELETE CASCADE,
    CONSTRAINT consignment_ibfk_2 FOREIGN KEY (supplier_id) REFERENCES supplier(supplier_id),
    CONSTRAINT consignment_ibfk_3 FOREIGN KEY (warehouse_id) REFERENCES warehouse(warehouse_id)
);


CREATE TABLE consignment_items (
    id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    consignment_id INT UNSIGNED NOT NULL,
    usku_id VARCHAR(64) NOT NULL,
    expected_qtt INT UNSIGNED NOT NULL,

    uom ENUM(
        'EA','PCS','PAC','BOX','CTN','CS','DZ','PAL',
        'KG','G','LBS','OZ','TN','L','ML','GAL','FLOZ',
        'M','CM','FT','M2','SQM') NOT NULL DEFAULT 'EA',

    UNIQUE KEY unique_consignment_usku (consignment_id, usku_id),

    CONSTRAINT consignment_items_ibfk_1 FOREIGN KEY (consignment_id) REFERENCES consignment(consignment_id) ON DELETE CASCADE,
    CONSTRAINT consignment_items_ibfk_2 FOREIGN KEY (usku_id) REFERENCES usku_record(usku_id)
);


CREATE TABLE consignment_inward_records(
    item_id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    received_qtt INT UNSIGNED NOT NULL,
    accepted INT UNSIGNED NOT NULL,
    rejected INT UNSIGNED NOT NULL,
    rejection_remarks JSON DEFAULT NULL,
    qc_notes TEXT,
    batch_num VARCHAR(256),
    `expiry_date` DATE,

    FOREIGN KEY(item_id) REFERENCES consignment_items(id) ON DELETE CASCADE
)


CREATE TABLE grn (
    consignment_id INT UNSIGNED PRIMARY KEY,
    grn_number VARCHAR(64) NOT NULL UNIQUE,
    inspection_status ENUM('Passed', 'Failed', 'Partial') NOT NULL,
    remarks TEXT,
    received_by VARCHAR(255),
    approved_by VARCHAR(255),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT grn_ibfk_1 FOREIGN KEY (consignment_id) REFERENCES consignment(consignment_id) ON DELETE CASCADE
);


CREATE TABLE consignment_shipment (
    consignment_id INT UNSIGNED PRIMARY KEY,
    vehicle_no VARCHAR(36),
    transporter VARCHAR(128),
    delivery_challan_no VARCHAR(128),
    expected_delivery_date DATE,

    CONSTRAINT consignment_shipment_ibfk_1 FOREIGN KEY (consignment_id) REFERENCES consignment(consignment_id) ON DELETE CASCADE
);
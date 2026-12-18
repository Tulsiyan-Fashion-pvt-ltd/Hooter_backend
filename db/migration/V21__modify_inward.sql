DROP TABLE IF EXISTS grn;
DROP TABLE IF EXISTS shipment;
DROP TABLE IF EXISTS consignment_items;
DROP TABLE IF EXISTS consignment;
CREATE TABLE consignment (
    consignment_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    brand_id VARCHAR(36) NOT NULL,
    supplier_id INT NOT NULL,
    warehouse_id INT NOT NULL,
    consignment_status ENUM('created', 'pending', 'completed', 'cancelled', 'draft') NOT NULL DEFAULT 'created',
    tracking_no VARCHAR(64) DEFAULT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,

    UNIQUE KEY unique_brand_tracking (brand_id, tracking_no),

    CONSTRAINT consignment_ibfk_1 FOREIGN KEY (brand_id) REFERENCES brand(brand_id) ON DELETE CASCADE,
    CONSTRAINT consignment_ibfk_2 FOREIGN KEY (supplier_id) REFERENCES supplier(supplier_id),
    CONSTRAINT consignment_ibfk_3 FOREIGN KEY (warehouse_id) REFERENCES warehouse(warehouse_id)
);


CREATE TABLE consignment_items (
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    consignment_id INT NOT NULL
    usku_id VARCHAR(64) NOT NULL,
    po VARCHAR(64),
    expected_qtt INT NOT NULL,
    received_qtt INT NOT NULL,
    accepted INT NOT NULL,
    rejected INT NOT NULL,
    rejection_remarks JSON DEFAULT NULL,
    qc_notes TEXT,
    uom ENUM(
        'EA','PCS','PAC','BOX','CTN','CS','DZ','PAL',
        'KG','G','LBS','OZ','TN','L','ML','GAL','FLOZ',
        'M','CM','FT','M2','SQM') NOT NULL DEFAULT 'EA',
    batch_num VARCHAR(256),
    expiry_date DATE,

    UNIQUE KEY unique_consignment_usku (consignment_id, usku_id),

    CONSTRAINT consignment_items_ibfk_1 FOREIGN KEY (consignment_id) REFERENCES consignment(consignment_id) ON DELETE CASCADE,
    CONSTRAINT consignment_items_ibfk_2 FOREIGN KEY (usku_id) REFERENCES usku_record(usku_id)
);


CREATE TABLE grn (
    consignment_id INT NOT NULL PRIMARY KEY,
    grn_number VARCHAR(64) NOT NULL UNIQUE,
    inspection_status ENUM('passed', 'failed', 'partial') NOT NULL,
    remarks TEXT,
    received_by VARCHAR(255),
    approved_by VARCHAR(255),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT grn_ibfk_1 FOREIGN KEY (consignment_id) REFERENCES consignment(consignment_id) ON DELETE CASCADE
);


CREATE TABLE consignment_shipment (
    consignment_id INT NOT NULL PRIMARY KEY,
    vehicle_no VARCHAR(36),
    transporter VARCHAR(128),
    delivery_challan_no VARCHAR(128),
    expected_delivery_date DATE,
    arrival_date DATE,

    CONSTRAINT consignment_shipment_ibfk_1 FOREIGN KEY (consignment_id) REFERENCES consignment(consignment_id) ON DELETE CASCADE
);
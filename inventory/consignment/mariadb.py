from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime
from traceback import print_exc


class Write:
    """Create consignment and related records."""

    @staticmethod
    async def consignment(data: dict, brand_id: str) -> dict:
        """Create a consignment with multiple products and shipment details."""

        conn = None

        try:
            if not isinstance(data, dict):
                raise ValueError("Invalid consignment payload")

            items = data.get("usku_ids")

            if not isinstance(items, dict) or not items:
                raise ValueError("At least one product is required")

            if not data.get("supplier_id") or not data.get("warehouse_id"):
                raise ValueError("Supplier and warehouse are required")

            shipment = data.get("shipment")

            if shipment is not None and not isinstance(shipment, dict):
                raise ValueError("Invalid shipment payload")

            for usku_id, item in items.items():
                if not isinstance(item, dict):
                    raise ValueError(f"Invalid product payload for {usku_id}")

                expected_qtt = item.get("expected_qtt")

                if (
                    not isinstance(expected_qtt, int)
                    or isinstance(expected_qtt, bool)
                    or expected_qtt <= 0
                ):
                    raise ValueError(
                        f"Invalid expected quantity for {usku_id}"
                    )

            pool = current_app.pool

            async with pool.acquire() as conn:
                await conn.begin()

                async with conn.cursor(cursor=DictCursor) as cursor:

                    # Check whether all products belong to the brand.
                    usku_ids = list(items.keys())
                    placeholders = ", ".join(["%s"] * len(usku_ids))

                    await cursor.execute(
                        f"""
                        SELECT usku_id
                        FROM usku_record
                        WHERE brand_id = %s
                        AND usku_id IN ({placeholders})
                        """,
                        (brand_id, *usku_ids)
                    )

                    valid_products = {
                        row["usku_id"] for row in await cursor.fetchall()
                    }

                    if valid_products != set(usku_ids):
                        raise ValueError("Invalid product for this brand")

                    # Create consignment.
                    await cursor.execute(
                        """
                        INSERT INTO consignment (
                            brand_id, supplier_id, warehouse_id, tracking_no
                        )
                        VALUES (%s, %s, %s, %s)
                        """,
                        (
                            brand_id,
                            data["supplier_id"],
                            data["warehouse_id"],
                            data.get("tracking_no")
                        )
                    )

                    consignment_id = cursor.lastrowid

                    # Prepare all product records.
                    values = []

                    for usku_id, item in items.items():
                        values.append((
                            consignment_id,
                            usku_id,
                            item.get("po"),
                            item["expected_qtt"],
                            0,
                            0,
                            0,
                            item.get("rejection_remarks"),
                            item.get("qc_notes"),
                            item.get("uom", "EA"),
                            item.get("batch_num"),
                            item.get("expiry_date")
                        ))

                    # Insert multiple products.
                    await cursor.executemany(
                        """
                        INSERT INTO consignment_items (
                            consignment_id, usku_id, po,
                            expected_qtt, received_qtt,
                            accepted, rejected, rejection_remarks,
                            qc_notes, uom, batch_num, expiry_date
                        )
                        VALUES (
                            %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s, %s
                        )
                        """,
                        values
                    )

                    # Insert shipment details if provided.
                    if shipment is not None:
                        await cursor.execute(
                            """
                            INSERT INTO consignment_shipment (
                                consignment_id, vehicle_no, transporter,
                                delivery_challan_no,
                                expected_delivery_date, arrival_date
                            )
                            VALUES (%s, %s, %s, %s, %s, %s)
                            """,
                            (
                                consignment_id,
                                shipment.get("vehicle_no"),
                                shipment.get("transporter"),
                                shipment.get("delivery_challan_no"),
                                shipment.get("expected_delivery_date"),
                                shipment.get("arrival_date")
                            )
                        )

                await conn.commit()

            return {
                "status": "successful",
                "message": "Consignment created successfully",
                "consignment_id": consignment_id
            }

        except Exception as e:
            if conn:
                await conn.rollback()

            print(f"Error creating consignment: {e}")
            print_exc()

            return {
                "status": "failed",
                "error": e.args
            }


class Update:
    """Update consignment and GRN records."""

    @staticmethod
    async def consignment(data: dict, brand_id: str) -> dict:
        """Update received, accepted and rejected quantities."""

        conn = None

        try:
            if not isinstance(data, dict):
                raise ValueError("Invalid consignment payload")

            consignment_id = data.get("consignment_id")
            items = data.get("usku_ids")

            if not consignment_id:
                raise ValueError("Consignment ID is required")

            if not isinstance(items, dict) or not items:
                raise ValueError("At least one product is required")

            pool = current_app.pool

            async with pool.acquire() as conn:
                await conn.begin()

                async with conn.cursor(cursor=DictCursor) as cursor:

                    # Check consignment belongs to the brand.
                    await cursor.execute(
                        """
                        SELECT consignment_status
                        FROM consignment
                        WHERE consignment_id = %s
                        AND brand_id = %s
                        FOR UPDATE
                        """,
                        (consignment_id, brand_id)
                    )

                    consignment = await cursor.fetchone()

                    if not consignment:
                        raise ValueError("Consignment not found")

                    if consignment["consignment_status"] in (
                        "completed", "cancelled"
                    ):
                        raise ValueError("Consignment cannot be updated")

                    usku_ids = list(items.keys())
                    placeholders = ", ".join(["%s"] * len(usku_ids))

                    # Fetch and lock existing product records.
                    await cursor.execute(
                        f"""
                        SELECT usku_id, expected_qtt,
                               received_qtt, accepted, rejected
                        FROM consignment_items
                        WHERE consignment_id = %s
                        AND usku_id IN ({placeholders})
                        FOR UPDATE
                        """,
                        (consignment_id, *usku_ids)
                    )

                    products = {
                        row["usku_id"]: row
                        for row in await cursor.fetchall()
                    }

                    if set(products) != set(usku_ids):
                        raise ValueError("Invalid consignment product")

                    values = []

                    for usku_id, item in items.items():

                        if not isinstance(item, dict):
                            raise ValueError(
                                f"Invalid product payload for {usku_id}"
                            )

                        received = item.get("received", 0)
                        rejected = item.get("rejected", 0)

                        if (
                            not isinstance(received, int)
                            or isinstance(received, bool)
                            or not isinstance(rejected, int)
                            or isinstance(rejected, bool)
                            or received < 0
                            or rejected < 0
                            or rejected > received
                        ):
                            raise ValueError(
                                f"Invalid received/rejected quantity for {usku_id}"
                            )

                        product = products[usku_id]

                        if (
                            product["received_qtt"] + received
                            > product["expected_qtt"]
                        ):
                            raise ValueError(
                                f"Received quantity exceeds expected quantity for {usku_id}"
                            )

                        accepted = received - rejected

                        values.append((
                            received,
                            accepted,
                            rejected,
                            item.get("rejection_remarks"),
                            consignment_id,
                            usku_id
                        ))

                    # Update all product quantities.
                    await cursor.executemany(
                        """
                        UPDATE consignment_items
                        SET received_qtt = received_qtt + %s,
                            accepted = accepted + %s,
                            rejected = rejected + %s,
                            rejection_remarks = COALESCE(
                                %s, rejection_remarks
                            )
                        WHERE consignment_id = %s
                        AND usku_id = %s
                        """,
                        values
                    )

                    # Update consignment status if provided.
                    status = data.get("status")

                    if status:
                        if status not in (
                            "created", "pending", "completed",
                            "cancelled", "draft"
                        ):
                            raise ValueError("Invalid consignment status")

                        await cursor.execute(
                            """
                            UPDATE consignment
                            SET consignment_status = %s
                            WHERE consignment_id = %s
                            AND brand_id = %s
                            """,
                            (status, consignment_id, brand_id)
                        )

                await conn.commit()

            return {
                "status": "successful",
                "message": "Consignment updated successfully"
            }

        except Exception as e:
            if conn:
                await conn.rollback()

            print(f"Error updating consignment: {e}")
            print_exc()

            return {
                "status": "failed",
                "error": e.args
            }

    @staticmethod
    async def grn(data: dict, brand_id: str) -> dict:
        """Confirm GRN and update inventory stock."""

        conn = None

        try:
            if not isinstance(data, dict):
                raise ValueError("Invalid GRN payload")

            consignment_id = data.get("consignment_id")
            grn = data.get("grn")

            if not consignment_id:
                raise ValueError("Consignment ID is required")

            if not isinstance(grn, dict):
                raise ValueError("GRN details are required")

            inspection_status = grn.get("inspection_status")

            if inspection_status not in ("passed", "failed", "partial"):
                raise ValueError("Invalid GRN inspection status")

            pool = current_app.pool

            async with pool.acquire() as conn:
                await conn.begin()

                async with conn.cursor(cursor=DictCursor) as cursor:

                    # Verify consignment and get its warehouse.
                    await cursor.execute(
                        """
                        SELECT warehouse_id, consignment_status
                        FROM consignment
                        WHERE consignment_id = %s
                        AND brand_id = %s
                        FOR UPDATE
                        """,
                        (consignment_id, brand_id)
                    )

                    consignment = await cursor.fetchone()

                    if not consignment:
                        raise ValueError("Consignment not found")

                    if consignment["consignment_status"] in (
                        "completed", "cancelled"
                    ):
                        raise ValueError("Consignment cannot be confirmed")

                    # Get accepted quantities for all products.
                    await cursor.execute(
                        """
                        SELECT usku_id, accepted
                        FROM consignment_items
                        WHERE consignment_id = %s
                        """,
                        (consignment_id,)
                    )

                    products = await cursor.fetchall()

                    if not products:
                        raise ValueError("No products found in consignment")

                    # Generate GRN number.
                    grn_number = (
                        f"GRN-{datetime.now().year}-{consignment_id}"
                    )

                    # Insert GRN.
                    await cursor.execute(
                        """
                        INSERT INTO grn (
                            consignment_id, grn_number,
                            inspection_status, remarks,
                            received_by, approved_by
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (
                            consignment_id,
                            grn_number,
                            inspection_status,
                            grn.get("remarks"),
                            grn.get("received_by"),
                            grn.get("approved_by")
                        )
                    )

                    # Only a passed GRN adds accepted quantities to stock.
                    if inspection_status == "passed":

                        stock_values = [
                            (
                                consignment["warehouse_id"],
                                product["usku_id"],
                                product["accepted"]
                            )
                            for product in products
                            if product["accepted"] > 0
                        ]

                        if stock_values:
                            await cursor.executemany(
                                """
                                INSERT INTO master_inventory (
                                    warehouse_id, usku_id, stock, status
                                )
                                VALUES (%s, %s, %s, 'active')
                                ON DUPLICATE KEY UPDATE
                                    stock = stock + VALUES(stock),
                                    status = 'active'
                                """,
                                stock_values
                            )

                        # A passed GRN completes the consignment.
                        await cursor.execute(
                            """
                            UPDATE consignment
                            SET consignment_status = 'completed'
                            WHERE consignment_id = %s
                            AND brand_id = %s
                            """,
                            (consignment_id, brand_id)
                        )

                await conn.commit()

            return {
                "status": "successful",
                "message": "GRN confirmed successfully",
                "grn_number": grn_number
            }

        except Exception as e:
            if conn:
                await conn.rollback()

            print(f"Error confirming GRN: {e}")
            print_exc()

            return {
                "status": "failed",
                "error": e.args
            }


class Fetch:
    """Fetch consignment records and counts."""

    @staticmethod
    async def consignment_count(brand_id: str) -> dict:
        """Fetch consignment counts for a brand."""

        try:
            pool = current_app.pool

            async with pool.acquire() as conn:
                async with conn.cursor(cursor=DictCursor) as cursor:

                    await cursor.execute(
                        """
                        SELECT
                            COUNT(consignment_id) AS total,
                            COUNT(CASE WHEN consignment_status = 'completed'
                                THEN 1 END) AS completed,
                            COUNT(CASE WHEN consignment_status = 'pending'
                                THEN 1 END) AS pending,
                            COUNT(CASE WHEN consignment_status = 'created'
                                THEN 1 END) AS created,
                            COUNT(CASE WHEN consignment_status = 'draft'
                                THEN 1 END) AS draft,
                            COUNT(CASE WHEN consignment_status = 'cancelled'
                                THEN 1 END) AS cancelled
                        FROM consignment
                        WHERE brand_id = %s
                        """,
                        (brand_id,)
                    )

                    return await cursor.fetchone()

        except Exception as e:
            print(f"Error fetching consignment count: {e}")
            print_exc()
            return {"error": e.args}

    @staticmethod
    async def consignment(
        condition: str = None,
        brand_id: str = None,
        consignment_id: str = None
    ):
        """Fetch a consignment or list consignments for a brand."""

        try:
            pool = current_app.pool

            async with pool.acquire() as conn:
                async with conn.cursor(cursor=DictCursor) as cursor:

                    if consignment_id:

                        await cursor.execute(
                            """
                            SELECT
                                c.consignment_id,
                                c.brand_id,
                                c.supplier_id,
                                c.warehouse_id,
                                c.consignment_status,
                                c.tracking_no,
                                c.created_at,
                                c.updated_at,
                                s.name AS supplier,
                                ci.id AS item_id,
                                ci.usku_id,
                                ci.po,
                                ci.expected_qtt,
                                ci.received_qtt,
                                ci.accepted,
                                ci.rejected,
                                ci.rejection_remarks,
                                ci.qc_notes,
                                ci.uom,
                                ci.batch_num,
                                ci.expiry_date,
                                cs.vehicle_no,
                                cs.transporter,
                                cs.delivery_challan_no,
                                cs.expected_delivery_date,
                                cs.arrival_date,
                                g.grn_number,
                                g.inspection_status,
                                g.remarks AS grn_remarks,
                                g.received_by,
                                g.approved_by
                            FROM consignment AS c
                            INNER JOIN supplier AS s
                                ON c.supplier_id = s.supplier_id
                            LEFT JOIN consignment_items AS ci
                                ON c.consignment_id = ci.consignment_id
                            LEFT JOIN consignment_shipment AS cs
                                ON c.consignment_id = cs.consignment_id
                            LEFT JOIN grn AS g
                                ON c.consignment_id = g.consignment_id
                            WHERE c.consignment_id = %s
                            AND c.brand_id = %s
                            """,
                            (consignment_id, brand_id)
                        )

                        rows = await cursor.fetchall()

                        if not rows:
                            return None

                        result = dict(rows[0])
                        result.pop("item_id", None)
                        result.pop("usku_id", None)
                        result.pop("po", None)
                        result.pop("expected_qtt", None)
                        result.pop("received_qtt", None)
                        result.pop("accepted", None)
                        result.pop("rejected", None)
                        result.pop("rejection_remarks", None)
                        result.pop("qc_notes", None)
                        result.pop("uom", None)
                        result.pop("batch_num", None)
                        result.pop("expiry_date", None)

                        result["usku_ids"] = {}

                        for row in rows:
                            if row["usku_id"]:
                                result["usku_ids"][row["usku_id"]] = {
                                    "item_id": row["item_id"],
                                    "po": row["po"],
                                    "expected_qtt": row["expected_qtt"],
                                    "received_qtt": row["received_qtt"],
                                    "accepted": row["accepted"],
                                    "rejected": row["rejected"],
                                    "rejection_remarks": row["rejection_remarks"],
                                    "qc_notes": row["qc_notes"],
                                    "uom": row["uom"],
                                    "batch_num": row["batch_num"],
                                    "expiry_date": row["expiry_date"]
                                }

                        return result

                    conditions = {
                        "completed": "c.consignment_status = 'completed'",
                        "pending": "c.consignment_status = 'pending'",
                        "created": "c.consignment_status = 'created'",
                        "draft": "c.consignment_status = 'draft'",
                        "cancelled": "c.consignment_status = 'cancelled'"
                    }

                    where_condition = conditions.get(condition, "1=1")

                    await cursor.execute(
                        f"""
                        SELECT
                            c.consignment_id,
                            c.consignment_status,
                            c.created_at,
                            c.updated_at,
                            c.tracking_no,
                            s.name AS supplier
                        FROM consignment AS c
                        INNER JOIN supplier AS s
                            ON c.supplier_id = s.supplier_id
                        WHERE c.brand_id = %s
                        AND {where_condition}
                        ORDER BY c.created_at DESC
                        """,
                        (brand_id,)
                    )

                    return await cursor.fetchall()

        except Exception as e:
            print(f"Error fetching consignment: {e}")
            print_exc()
            return {"error": e.args}
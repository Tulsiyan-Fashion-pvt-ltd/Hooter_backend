from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime


class Write:
    """Create a consignment and its related records."""

    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool

    async def consignment(self, data: dict, brand_id: str) -> str:
        """
        Creates a consignment with its product and shipment details.

        Args:
            data: supplier_id, warehouse_id, tracking_no,
                  usku_ids and shipment
            brand_id: Brand ID from the authenticated session.

        Returns:
            consignment_id or "error"
        """
        pool = self.pool

        async with pool.acquire() as connection:
            await connection.begin()
            try:
                async with connection.cursor() as cursor:

                    items = data.get("usku_ids", {})

                    if not isinstance(items, dict) or len(items) != 1:
                        raise ValueError("Exactly one product is supported by the current schema")

                    usku_id, item = next(iter(items.items()))

                    query = """
                        INSERT INTO consignment (
                            brand_id, supplier_id, warehouse_id, tracking_no
                        )
                        VALUES (%s, %s, %s, %s)
                    """
                    values = (
                        brand_id,
                        data.get("supplier_id"),
                        data.get("warehouse_id"),
                        data.get("tracking_no")
                    )
                    await cursor.execute(query, values)

                    consignment_id = cursor.lastrowid

                    query = """
                        INSERT INTO consignment_items (
                            consignment_id, usku_id, po,
                            expected_qtt, received_qtt,
                            accepted, rejected, uom,
                            batch_num, expiry_date
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """
                    values = (
                        consignment_id,
                        usku_id,
                        item.get("po"),
                        item.get("expected_qtt"),
                        0,
                        0,
                        0,
                        item.get("uom", "EA"),
                        item.get("batch_num"),
                        item.get("expiry_date")
                    )
                    await cursor.execute(query, values)

                    shipment = data.get("shipment")

                    if shipment:
                        query = """
                            INSERT INTO consignment_shipment (
                                consignment_id, vehicle_no, transporter,
                                delivery_challan_no,
                                expected_delivery_date, arrival_date
                            )
                            VALUES (%s, %s, %s, %s, %s, %s)
                        """
                        values = (
                            consignment_id,
                            shipment.get("vehicle_no"),
                            shipment.get("transporter"),
                            shipment.get("delivery_challan_no"),
                            shipment.get("expected_delivery_date"),
                            shipment.get("arrival_date")
                        )
                        await cursor.execute(query, values)

                    await connection.commit()
                    return str(consignment_id)

            except Exception as e:
                await connection.rollback()
                print(f"Error encountered while creating consignment\n{e}")
                return "error"


class Update:
    """Update consignment receiving details and create its GRN."""

    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool

    async def consignment(self, data: dict, brand_id: str) -> str:
        """
        Updates received quantities, stock and GRN details.

        Returns:
            GRN number, "not allowed", or "error"
        """
        pool = self.pool

        async with pool.acquire() as connection:
            await connection.begin()
            try:
                async with connection.cursor(cursor=DictCursor) as cursor:

                    consignment_id = data.get("consignment_id")
                    status = data.get("status")

                    if status not in (
                        "created", "pending", "completed",
                        "cancelled", "draft"
                    ):
                        raise ValueError("Invalid consignment status")

                    query = """
                        SELECT consignment_status
                        FROM consignment
                        WHERE consignment_id = %s AND brand_id = %s
                        FOR UPDATE
                    """
                    values = (consignment_id, brand_id)
                    await cursor.execute(query, values)
                    previous = await cursor.fetchone()

                    if not previous:
                        return "not found"

                    if previous.get("consignment_status") in (
                        "completed", "cancelled"
                    ):
                        await connection.rollback()
                        return "not allowed"

                    query = """
                        UPDATE consignment
                        SET consignment_status = %s
                        WHERE consignment_id = %s AND brand_id = %s
                    """
                    values = (status, consignment_id, brand_id)
                    await cursor.execute(query, values)

                    for unit in data.get("usku_ids", []):

                        received = unit.get("received", 0)
                        rejected = unit.get("rejected", 0)

                        if received < 0 or rejected < 0 or rejected > received:
                            raise ValueError("Invalid received/rejected quantity")

                        accepted = received - rejected

                        query = """
                            UPDATE consignment_items
                            SET received_qtt = received_qtt + %s,
                                accepted = accepted + %s,
                                rejected = rejected + %s
                            WHERE consignment_id = %s AND usku_id = %s
                        """
                        values = (
                            received, accepted, rejected,
                            consignment_id, unit.get("usku_id")
                        )
                        await cursor.execute(query, values)

                        if cursor.rowcount == 0:
                            raise ValueError("Consignment item not found")

                        query = """
                            UPDATE catalog
                            JOIN usku_record AS u
                                ON catalog.usku_id = u.usku_id
                            SET catalog.product_stock =
                                catalog.product_stock + %s
                            WHERE catalog.usku_id = %s
                              AND u.brand_id = %s
                        """
                        values = (accepted, unit.get("usku_id"), brand_id)
                        await cursor.execute(query, values)

                    grn = data.get("grn", {})
                    inspection_status = grn.get("inspection_status")

                    if inspection_status not in ("passed", "failed", "partial"):
                        raise ValueError("Invalid GRN inspection status")

                    grn_number = (
                        f"GRN-{datetime.now().year}-{consignment_id}"
                    )

                    query = """
                        INSERT INTO grn (
                            consignment_id, grn_number,
                            inspection_status, remarks,
                            received_by, approved_by
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                            inspection_status = VALUES(inspection_status),
                            remarks = VALUES(remarks),
                            received_by = VALUES(received_by),
                            approved_by = VALUES(approved_by)
                    """
                    values = (
                        consignment_id,
                        grn_number,
                        inspection_status,
                        grn.get("remarks"),
                        grn.get("received_by"),
                        grn.get("approved_by")
                    )
                    await cursor.execute(query, values)

                    await connection.commit()
                    return grn_number

            except Exception as e:
                await connection.rollback()
                print(
                    f"Error encountered while updating consignment "
                    f"for brand {brand_id}\n{e}"
                )
                return "error"


class Fetch:
    """Fetch consignment records and counts."""

    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool

    async def consignment_count(self, brand_id: str) -> dict:
        """
        Returns the consignment counts for a brand.
        """
        pool = self.pool

        async with pool.acquire() as connection:
            try:
                async with connection.cursor(cursor=DictCursor) as cursor:

                    query = """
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
                    """
                    values = (brand_id,)
                    await cursor.execute(query, values)
                    result = await cursor.fetchone()

                    return result if result else None

            except Exception as e:
                print(
                    f"Error encountered while fetching consignment "
                    f"count for {brand_id}\n{e}"
                )
                return "error"

    async def consignment(
        self, condition: str = None,
        brand_id: str = None, consignment_id: str = None
    ):
        """
        Fetches a particular consignment or lists consignments
        belonging to a brand.
        """
        pool = self.pool

        async with pool.acquire() as connection:
            try:
                async with connection.cursor(cursor=DictCursor) as cursor:

                    if consignment_id:
                        query = """
                            SELECT
                                c.consignment_id,
                                c.created_at,
                                c.updated_at,
                                c.consignment_status,
                                c.tracking_no,
                                s.name AS supplier,
                                ci.usku_id,
                                ci.po,
                                ci.expected_qtt,
                                ci.received_qtt,
                                ci.accepted,
                                ci.rejected,
                                ci.rejected_remarks,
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
                        """
                        values = (consignment_id, brand_id)
                        await cursor.execute(query, values)
                        result = await cursor.fetchone()

                        return result if result else None

                    conditions = {
                        "completed": "c.consignment_status = 'completed'",
                        "pending": "c.consignment_status = 'pending'",
                        "created": "c.consignment_status = 'created'",
                        "draft": "c.consignment_status = 'draft'",
                        "cancelled": "c.consignment_status = 'cancelled'"
                    }

                    where_condition = conditions.get(condition, "1=1")

                    query = f"""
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
                    """
                    values = (brand_id,)
                    await cursor.execute(query, values)
                    result = await cursor.fetchall()

                    return result

            except Exception as e:
                print(
                    f"Error encountered while fetching consignment "
                    f"for {brand_id}\n{e}"
                )
                return "error"
from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime
from traceback import print_exc


class Write:

    @staticmethod
    async def consignment(data: dict, brand_id: str) -> dict:

        pool = current_app.pool

        async with pool.acquire() as conn:
            async with conn.cursor(cursor=DictCursor) as cursor:
                try:
                    await conn.begin()

                    items = data["usku_ids"]
                    if not items:
                        raise ValueError("At least one product is required")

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

                    result = await cursor.fetchall()

                    if len(result) != len(usku_ids):
                        raise ValueError("Invalid product for this brand")

                    await cursor.execute(
                        """
                        INSERT INTO consignment
                        (brand_id, supplier_id, warehouse_id, tracking_no)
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
                    values = [
                        (
                            consignment_id,
                            usku_id,
                            item.get("po"),
                            item["expected_qtt"],
                            item.get("uom", "EA"),
                            item.get("batch_num"),
                            item.get("expiry_date")
                        )
                        for usku_id, item in items.items()
                    ]

                    await cursor.executemany(
                        """
                        INSERT INTO consignment_items
                        (
                            consignment_id, usku_id, po, expected_qtt, uom, batch_num, expiry_date
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        values
                    )

                    shipment = data.get("shipment")
                    if shipment:
                        await cursor.execute(
                            """
                            INSERT INTO consignment_shipment
                            (
                                consignment_id, vehicle_no, transporter, delivery_challan_no, expected_delivery_date, arrival_date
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

                    return {"consignment_id": consignment_id}

                except Exception as e:
                    await conn.rollback()
                    print_exc()
                    return {"status": "failed", "error": e.args}


class Update:

    @staticmethod
    async def consignment(data: dict, brand_id: str) -> dict:

        pool = current_app.pool

        async with pool.acquire() as conn:
            async with conn.cursor(cursor=DictCursor) as cursor:
                try:
                    await conn.begin()

                    consignment_id = data["consignment_id"]
                    items = data["usku_ids"]

                    if not items:
                        raise ValueError("At least one product is required")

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

                    result = await cursor.fetchone()

                    if not result:
                        raise ValueError("Consignment not found")

                    if result["consignment_status"] in (
                        "completed", "cancelled"
                    ):
                        raise ValueError("Consignment cannot be updated")

                    await cursor.execute(
                        """
                        SELECT usku_id, expected_qtt, received_qtt
                        FROM consignment_items
                        WHERE consignment_id = %s
                        FOR UPDATE
                        """,
                        (consignment_id,)
                    )

                    result = await cursor.fetchall()
                    existing_items = {item["usku_id"]: item for item in result}
                    values = []

                    for usku_id, item in items.items():

                        if usku_id not in existing_items:
                            raise ValueError(
                                f"Product {usku_id} not found in consignment"
                            )

                        received = item["received"]
                        rejected = item["rejected"]
                        accepted = received - rejected

                        if rejected > received:
                            raise ValueError("Rejected quantity cannot exceed received quantity")

                        existing = existing_items[usku_id]

                        if (
                            (existing["received_qtt"] or 0) + received
                            > existing["expected_qtt"]
                        ):
                            raise ValueError(f"Received quantity exceeds expected quantity for {usku_id}")

                        values.append((received,accepted,rejected,consignment_id,usku_id))

                    await cursor.executemany(
                        """
                        UPDATE consignment_items
                        SET received_qtt = COALESCE(received_qtt, 0) + %s,
                            accepted = COALESCE(accepted, 0) + %s,
                            rejected = COALESCE(rejected, 0) + %s
                        WHERE consignment_id = %s
                        AND usku_id = %s
                        """,
                        values
                    )

                    await cursor.execute(
                        """
                        UPDATE consignment
                        SET consignment_status = 'pending'
                        WHERE consignment_id = %s
                        AND brand_id = %s
                        """,
                        (consignment_id, brand_id)
                    )

                    await conn.commit()

                    return {"status": "success"}

                except Exception as e:
                    await conn.rollback()
                    print_exc()
                    return {"status": "failed", "error": e.args}

    @staticmethod
    async def complete_consignment(data: dict, brand_id: str) -> dict:

        pool = current_app.pool

        async with pool.acquire() as conn:
            async with conn.cursor(cursor=DictCursor) as cursor:
                try:
                    await conn.begin()

                    consignment_id = data["consignment_id"]
                    grn = data["grn"]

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

                    result = await cursor.fetchone()
                    if not result:
                        raise ValueError("Consignment not found")

                    if result["consignment_status"] in ("completed", "cancelled"):
                        raise ValueError("Consignment cannot be completed")

                    warehouse_id = result["warehouse_id"]

                    await cursor.execute(
                        """
                        SELECT usku_id, received_qtt, accepted, rejected
                        FROM consignment_items
                        WHERE consignment_id = %s
                        FOR UPDATE
                        """,
                        (consignment_id,)
                    )

                    items = await cursor.fetchall()

                    if not any(
                        (item["received_qtt"] or 0) > 0
                        for item in items
                    ):
                        raise ValueError("No products received")

                    grn_number = (f"GRN-{datetime.now().year}-{consignment_id}")
                    await cursor.execute(
                        """
                        INSERT INTO grn
                        (
                            consignment_id,
                            grn_number,
                            inspection_status,
                            remarks,
                            received_by,
                            approved_by
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (
                            consignment_id,
                            grn_number,
                            grn["inspection_status"],
                            grn.get("remarks"),
                            grn.get("received_by"),
                            grn.get("approved_by")
                        )
                    )

                    if grn["inspection_status"] == "passed":

                        values = [
                            (
                                warehouse_id,
                                item["usku_id"],
                                item["accepted"]
                            )
                            for item in items
                            if (item["accepted"] or 0) > 0
                        ]

                        if values:
                            await cursor.executemany(
                                """
                                INSERT INTO master_inventory
                                (warehouse_id, usku_id, stock)
                                VALUES (%s, %s, %s)
                                ON DUPLICATE KEY UPDATE
                                stock = stock + VALUES(stock)
                                """,
                                values
                            )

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

                    return {"grn_number": grn_number}

                except Exception as e:
                    await conn.rollback()
                    print_exc()
                    return {"status": "failed", "error": e.args}


class Fetch:

    @staticmethod
    async def consignment_count(brand_id: str) -> dict:

        pool = current_app.pool

        async with pool.acquire() as conn:
            async with conn.cursor(cursor=DictCursor) as cursor:
                try:
                    await cursor.execute(
                        """
                        SELECT consignment_status, COUNT(*) AS count
                        FROM consignment
                        WHERE brand_id = %s
                        GROUP BY consignment_status
                        """,
                        (brand_id,)
                    )

                    return await cursor.fetchall()

                except Exception as e:
                    print_exc()
                    return {"status": "failed", "error": e.args}

    @staticmethod
    async def consignment(
        condition: str,
        brand_id: str,
        consignment_id: int = None
    ):

        pool = current_app.pool

        async with pool.acquire() as conn:
            async with conn.cursor(cursor=DictCursor) as cursor:
                try:
                    if consignment_id is not None:

                        await cursor.execute(
                            """
                            SELECT *
                            FROM consignment
                            WHERE consignment_id = %s
                            AND brand_id = %s
                            """,
                            (consignment_id, brand_id)
                        )

                        result = await cursor.fetchone()

                        if not result:
                            return None

                        await cursor.execute(
                            """
                            SELECT *
                            FROM consignment_items
                            WHERE consignment_id = %s
                            """,
                            (consignment_id,)
                        )

                        items = await cursor.fetchall()

                        result["usku_ids"] = {
                            item["usku_id"]: item
                            for item in items
                        }

                        await cursor.execute(
                            """
                            SELECT *
                            FROM consignment_shipment
                            WHERE consignment_id = %s
                            """,
                            (consignment_id,)
                        )

                        result["shipment"] = await cursor.fetchone()

                        await cursor.execute(
                            """
                            SELECT *
                            FROM grn
                            WHERE consignment_id = %s
                            """,
                            (consignment_id,)
                        )

                        result["grn"] = await cursor.fetchone()

                        return result

                    query = """
                        SELECT *
                        FROM consignment
                        WHERE brand_id = %s
                    """

                    params = [brand_id]

                    if condition:
                        query += " AND consignment_status = %s"
                        params.append(condition)

                    query += " ORDER BY created_at DESC"

                    await cursor.execute(query, params)

                    return await cursor.fetchall()

                except Exception as e:
                    print_exc()
                    return {"status": "failed", "error": e.args}
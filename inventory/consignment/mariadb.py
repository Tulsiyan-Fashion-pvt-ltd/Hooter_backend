from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime
from traceback import print_exc
from typing import Literal



class Client:
    def __init__(self, cursor):
        self.cursor = cursor
        self.insert = self.Insert(self)

    class Insert:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def consignment(self, brand_id: str, consignment: dict[Literal[
                                                    'supplier_id',
                                                    'warehouse_id',
                                                    'po',
                                                    'tracking_no',
                                                    'arrival_date'
                                                    ], int| str
                                                ]) -> int:
            '''Create new consignment record'''
            query = '''
                INSERT INTO 
                    consignment(
                        brand_id, 
                        supplier_id, 
                        warehouse_id,
                        po, 
                        tracking_no,
                        arrival_date
                    )
                VALUES (%s, %s, %s, %s, %s, %s)
            '''
            values = (
                    brand_id,
                    consignment["supplier_id"],
                    consignment["warehouse_id"],
                    consignment.get('po'),
                    consignment.get("tracking_no"),
                    consignment['arrival_date']
                )
            await self.cursor.execute(query, values)
            return self.cursor.lastrowid


        async def consignment_shipment(self, consignment_id: int, shipment_info: dict[Literal[
            'consignment_id', 
            'vehicle_no', 
            'transporter', 
            'delivery_challan_no', 
            'expected_delivery_date'
            ], any]) -> None:
            """Insert consignment shipment info"""
            query = '''INSERT INTO 
                consignment_shipment
                (
                    consignment_id, 
                    vehicle_no,
                    transporter, 
                    delivery_challan_no, 
                    expected_delivery_date
                )
                VALUES (%s, %s, %s, %s, %s)
            '''
            values = (
                consignment_id,
                shipment_info.get("vehicle_no"),
                shipment_info.get("transporter"),
                shipment_info.get("delivery_challan_no"),
                shipment_info.get("expected_delivery_date")
            )
            await self.cursor.execute(query, values)
            return None


        async def consingment_items(self, consignment_id: int, consignment_items: list[dict[
            Literal[
                'usku_id',
                'expected_qtt',
                'uom'
            ], any
        ]]) -> None:
            """Insert items in the consignment"""
            query = '''INSERT INTO consignment_items
                (
                    consignment_id, usku_id, expected_qtt, uom
                )
                VALUES (%s, %s, %s, %s)
            '''
            values = [
                (
                    consignment_id,
                    item['usku_id'],
                    item["expected_qtt"],
                    item.get("uom", "EA")
                )
                for item in consignment_items
            ]
            await self.cursor.executemany(query, values)
            return None


        async def consignment_inward_records(self, inward_record: list[dict[
            Literal[
                'item_id',
                'received_qtt',
                'accepted',
                'rejected',
                'qc_notes',
                'rejection_remarks',
                'batch_num',
                'expiry_date'
            ], any
        ]]) -> None:
            '''Create the inward record for the consignment items'''
            query = '''
                INSERT INTO 
                    consignment_inward_records(
                        item_id,
                        received_qtt,
                        accepted,
                        rejected,
                        qc_notes,
                        rejection_remarks,
                        batch_num,
                        expiry_date
                    )
                VALUES(%s, %s, %s, %s, %s, %s, %s, %s)
            '''
            values = [
                (   
                    item['item_id'],
                    item['received_qtt'],
                    item['accepted'],
                    item['rejected'],
                    item.get('qc_notes'),
                    item.get('rejection_remarks'),
                    item.get('batch_num'),
                    item.get('expiry_date')
                ) for item in inward_record
            ]
            await self.cursor.executemany(query, values)
            return None


        async def grn(self, consignment_id, grn: dict[
            Literal[
                'grn_number',
                'inspection_status',
                'remarks',
                'recieved_by',
                'approved_by'
            ]
        ]) -> None:
            '''Insert GRN'''
            query = '''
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
            '''
            values = (
                consignment_id,
                grn["grn_number"],
                grn["inspection_status"],
                grn.get("remarks"),
                grn.get("received_by"),
                grn.get("approved_by")
            )
            await self.cursor.execute(query, values)
            return None



    class Update:

        @staticmethod
        async def consignment(consignment: dict[Literal[
                                                    'supplier_id',
                                                    'warehouse_id',
                                                    'tracking_no',
                                                    'usku_ids'
                                                ], list[dict[Literal['usku_id',
                                                            'po',
                                                            'expected_qtt',
                                                            'uom'
                                                            ], 
                                                        any]
                                                    ]| any
                                            ], consignment_id: int) -> dict:

            pool = current_app.pool

            async with pool.acquire() as conn: 
                async with conn.cursor(cursor=DictCursor) as cursor:
                    try:
                        await conn.begin()
                        # checking the consignment status
                        query = '''
                            SELECT
                                consignment_status
                            FROM 
                                consignment
                            WHERE 
                                consignment_id = %s
                            FOR UPDATE
                        '''
                        values = (consignment_id, )
                        await cursor.execute(query, values)
                        status = await cursor.fetchone()
                        if status.get('consignment_status') != 'Created':
                            raise Exception('Consignment is not available for update')

                        # update the consignment details
                        consignment_items = consignment["usku_ids"]
                        if not consignment_items:
                            raise ValueError("At least one product is required")

                        await cursor.execute(
                            """
                            UPDATE 
                                consignment
                            SET 
                                supplier_id = %s, 
                                warehouse_id = %s, 
                                tracking_no = %s
                            """,
                            (
                                consignment["supplier_id"],
                                consignment["warehouse_id"],
                                consignment.get("tracking_no")
                            )
                        )


                        '''Consigment shipment details'''
                        shipment = consignment.get("shipment")
                        if shipment:
                            '''Remove shipment'''
                            await cursor.execute('''
                                DELETE FROM
                                    consignment_shipment
                                WHERE consignment_id = %s
                            ''', (consignment_id, ))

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

                        '''"Removing and inserting consignment items'''
                        await cursor.execute('''
                            DELETE FROM
                                consignment_items
                            WHERE consignment_id = %s
                        ''', (consignment_id, ))

                        values = [
                            (
                                consignment_id,
                                item['usku_id'],
                                item.get("po"),
                                item["expected_qtt"],
                                item.get("uom", "EA")
                            )
                            for item in consignment_items
                        ]

                        await cursor.executemany(
                            """
                            INSERT INTO consignment_items
                            (
                                consignment_id, usku_id, po, expected_qtt, uom
                            )
                            VALUES (%s, %s, %s, %s, %s)
                            """,
                            values
                        )
                        await conn.commit()
                        return None

                    except Exception as e:
                        await conn.rollback()
                        print_exc()
                        raise Exception(e)
        


        async def consignment_inward(consignment_id: int, inward_report: list[dict[
                                                                                Literal[
                                                                                    'usku_id',
                                                                                    'received_qtt',
                                                                                    'accepted',
                                                                                    'rejected',
                                                                                    'qc_notes',
                                                                                    'rejection_remarks',
                                                                                    'batch_num',
                                                                                    'expiry_date'
                                                                                ], int| str
                                                                            ]]) -> None:
            '''Update consignment inwarding report'''
            query = '''
                UPDATE 
                    consignment_items
                SET
                    received_qtt = %s,
                    accepted = %s,
                    rejected = %s,
                    qc_notes = %s,
                    rejection_remarks = %s,
                    batch_num = %s,
                    expiry_date = %s
                WHERE
                    consignment_id = %s 
                    AND
                    usku_id = %s        
            '''
            values = [(
                item['received_qtt'],
                item['accepted'],
                item['rejected'],
                item.get('qc_notes'),
                item.get('rejection_remarks'),
                item.get('batch_num'),
                item.get('expiry_date'),
                consignment_id,
                item['usku_id']
            ) for item in inward_report]
            async with current_app.pool.acquire() as connection:
                async with connection.cursor() as cursor:
                    await cursor.executemany(query, values)
            return None



        @staticmethod
        async def complete_consignment(consignment: dict, brand_id: str) -> dict:

            pool = current_app.pool

            async with pool.acquire() as conn:
                async with conn.cursor(cursor=DictCursor) as cursor:
                    try:
                        await conn.begin()

                        consignment_id = consignment["consignment_id"]
                        grn = consignment["grn"]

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
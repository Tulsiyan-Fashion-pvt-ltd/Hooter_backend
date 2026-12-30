from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime
from traceback import print_exc
from typing import Literal
from . import models
from os import getenv
from dotenv import load_dotenv

load_dotenv()



class Client:
    def __init__(self, cursor):
        self.cursor = cursor
        self.insert = self.Insert(self)
        self.fetch = self.Fetch(self)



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
                                status
                            FROM 
                                consignment
                            WHERE 
                                consignment_id = %s
                            FOR UPDATE
                        '''
                        values = (consignment_id, )
                        await cursor.execute(query, values)
                        status = await cursor.fetchone()
                        if status.get('status') != 'Created':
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
                            SELECT warehouse_id, status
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

                        if result["status"] in ("completed", "cancelled"):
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
                            SET status = 'completed'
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
        def __init__(self, parent):
            self.cursor = parent.cursor



        @staticmethod
        async def consignment_count(brand_id: str) -> dict:

            pool = current_app.pool

            async with pool.acquire() as conn:
                async with conn.cursor(cursor=DictCursor) as cursor:
                    try:
                        await cursor.execute(
                            """
                            SELECT status, COUNT(*) AS count
                            FROM consignment
                            WHERE brand_id = %s
                            GROUP BY status
                            """,
                            (brand_id,)
                        )

                        return await cursor.fetchall()

                    except Exception as e:
                        print_exc()
                        return {"status": "failed", "error": e.args}


        async def consignments(
            self, brand_id: int, 
            limit: int = 10, 
            offset: int = 0, 
            filters: dict = None, 
            order: Literal['created_at', 'updated_at'] = 'updated_at',
            sort: Literal['ASC', 'DESC'] = 'DESC'
        ) -> dict:
            '''Get consingments data in pages and page data'''
            conditions = []
            values = [brand_id]

            if filters:
                # adding conditions
                if filters.get('status'):
                    conditions.append("c.status = %s")
                    values.append(filters['status'])

                if filters.get('arrival_date'):
                    arrival_date = filters.get('arrival_date')
                    conditions.append("c.arrival_date >= %s AND c.arrival_date <= %s")
                    values.extend([arrival_date['from'], arrival_date['to']])

                if filters.get('created_at'):
                    created_at = filters.get('created_at')
                    conditions.append("c.created_at >= %s AND c.created_at <= %s")
                    values.extend([created_at['from'], created_at['to']])

                if filters.get('updated_at'):
                    updated_at = filters.get('updated_at')
                    conditions.append("c.updated_at >= %s AND c.updated_at <= %s")
                    values.extend([updated_at['from'], updated_at['to']])

                if filters.get('warehouse_id'):
                    conditions.append("c.warehouse_id = %s")
                    values.append(filters['warehouse_id'])

                if filters.get('supplier_id'):
                    conditions.append("c.supplier_id = %s")
                    values.append(filters['supplier_id'])

            values.append(limit)
            values.append(offset)
            
            query = f'''
                    SELECT 
                        c.consignment_id,
                        s.alias as supplier,
                        w.alias as warehouse,
                        c.po,
                        c.status as status,
                        c.arrival_date,
                        COUNT(i.id) as sku_count,
                        COALESCE(SUM(i.expected_qtt), 0) AS stocks,
                        c.created_at,
                        c.updated_at
                    FROM 
                        consignment as c
                    INNER JOIN
                        supplier as s
                        ON s.supplier_id = c.supplier_id
                    INNER JOIN
                        warehouse as w
                        ON w.warehouse_id = c.warehouse_id
                    INNER JOIN
                        consignment_items as i
                        ON i.consignment_id = c.consignment_id
                    WHERE 
                        c.brand_id = %s
                        AND
                        {f"{('AND').join(conditions)}" if conditions else "1=1"}
                    ORDER BY
                        {f"c.{order}"} {sort}
                    LIMIT %s OFFSET %s
                    FOR UPDATE
                '''
            await self.cursor.execute(query, values)
            consignments = await self.cursor.fetchall()
            return consignments


        async def total_consignments(
                self,
                brand_id: str
        ) -> int:
            '''Get total no. of consignments'''
            await self.cursor.execute('''
                SELECT 
                    COUNT(consignment_id) as total
                FROM 
                    consignment
                WHERE 
                    brand_id = %s
                FOR UPDATE
                ''',
                (brand_id, )
            )
            consignments = await self.cursor.fetchone()
            return consignments.get('total')


        async def consignment_headers(self, consignment_id: int) -> dict:
            '''Get consignment data. Including header and items'''
            query = ''' 
                    SELECT
                        c.supplier_id,
                        c.warehouse_id,
                        COUNT(i.id) as sku_count,
                        COALESCE(SUM(i.expected_qtt), 0) AS stocks,
                        c.po,
                        c.status,
                        c.tracking_no,
                        c.arrival_date,
                        c.created_at,
                        c.updated_at,
                        sh.vehicle_no,
                        sh.transporter,
                        sh.delivery_challan_no,
                        sh.expected_delivery_date,
                        g.grn_number
                    FROM 
                        consignment as c
                    INNER JOIN
                        supplier as s
                        ON s.supplier_id = c.supplier_id
                    INNER JOIN
                        warehouse as w
                        ON w.warehouse_id = c.warehouse_id
                    INNER JOIN
                        consignment_items as i
                        ON i.consignment_id = c.consignment_id
                    LEFT JOIN
                        consignment_shipment as sh
                        ON sh.consignment_id = c.consignment_id
                    LEFT JOIN
                        grn as g
                        ON
                            g.consignment_id = c.consignment_id
                    WHERE 
                        c.consignment_id = %s
                    FOR UPDATE
                '''
            values= (consignment_id, )
            await self.cursor.execute(query, values)
            return await self.cursor.fetchone()


        async def consignment_items(self, consignment_id: str) -> list[dict]:
            '''List of consignment items and there expected quantity and UOM'''
            query = f'''
                    SELECT
                        u.usku_id,
                        p.brand_name,
                        p.type_name,
                        u.sku_id,
                        COALESCE(u.product_title, p.product_title) as product_title,
                        CONCAT("{getenv('APP_DOMAIN')}/", img_url.image_url) as main_image,
                        i.expected_qtt,
                        i.uom
                    FROM consignment_items as i
                    INNER JOIN
                        usku_record as u
                        ON u.usku_id = i.usku_id
                    INNER JOIN
                        catalog_products as p
                        ON p.product_id = u.product_id
                    LEFT JOIN
                        product_images as img
                        ON 
                            img.usku_id = u.usku_id
                        AND
                            img.image_type = 'main'
                    LEFT JOIN
                        image_urls as img_url
                        ON 
                            img_url.image_id = img.id
                            AND
                            img_url.image_variation = "webp_card"
                    WHERE
                        i.consignment_id = %s
                    FOR UPDATE
                '''
            values = (consignment_id, )
            await self.cursor.execute(query, values)
            return await self.cursor.fetchall()

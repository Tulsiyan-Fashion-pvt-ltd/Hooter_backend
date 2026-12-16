from quart import current_app
from asyncmy.cursors import DictCursor
from datetime import datetime
from traceback import print_exc
from typing import Literal
from config import _allow_max_records_per_page
from os import getenv
from dotenv import load_dotenv
from .helper import clean_weight, remove_all_whitespaces_from_tags
from utils.text import Format

load_dotenv()

class Client:
    def __init__(self, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool
        self.insert = self.Insert(self)
        self.update = self.Update(self)
        self.delete = self.Delete(self)
        self.fetch = self.Fetch(self)



    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool

        async def product(self, product):
            pool = self.pool
            net_weight_kg = clean_weight(product.get("net_weight_kg"))
            dead_weight_kg = clean_weight(product.get("dead_weight_kg"))
            volumetric_weight_kg = clean_weight(product.get("volumetric_weight_kg"))


            async with pool.acquire() as connection:
                await connection.begin()
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:

                        '''usku_record query'''
                        usku_query = '''insert into usku_record
                                    (usku_id, brand_id, sku_id, type_id, type_name)
                                    values
                                    (%s, %s, %s, %s, %s)
                                '''
                        usku_values = (product.get('usku_id'), product.get('brand_id'), product.get('sku_id')
                                       , product.get("type_id"), product.get('type_name'))

                        await cursor.execute(usku_query, usku_values)

                        '''catalog query'''
                        catalog_query = '''insert into catalog
                                            (usku_id, product_title, product_desc, price,
                                            compared_price, purchasing_cost, vendor, ean, hsn, gtin, upc, isbn,
                                            net_weight_kg, dead_weight_kg,
                                            volumetric_weight_kg, brand_name, tags)
                                            values
                                            (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                        '''

                        catalog_values = (product.get("usku_id"), Format.natural(product.get("product_title")), Format.natural(product.get("product_desc")),
                                          product.get("price", 0.00), product.get("compared_price", 0.00), product.get("purchasing_cost", 0.00),
                                          product.get("vendor"), product.get("ean"), product.get("hsn"), product.get("gtin"),
                                          product.get("upc"), product.get("isbn"),
                                          net_weight_kg, dead_weight_kg, volumetric_weight_kg,
                                          product.get("brand_name"), remove_all_whitespaces_from_tags(product.get('tags')))

                        await cursor.execute(catalog_query, catalog_values)


                        await connection.commit()
                        return {"error": None}

                except Exception as e:
                    await connection.rollback()
                    print(f"error encountered while adding a single product\n{e}")
                    return {"error": e.args[0]}



        async def bulk_product(self, products: list) -> dict:
            pool = self.pool
            async with pool.acquire() as connection:
                await connection.begin()
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        usku_query = '''insert into usku_record
                                    (usku_id, brand_id, sku_id, type_id)
                                    values
                                    (%s, %s, %s, %s)
                                '''
                        usku_values = [(product.get('usku_id'), product.get('brand_id'), product.get('sku_id')
                                       , product.get("type_id"))
                                        for product in products if products
                                       ]

                        catalog_query = '''insert into catalog
                                            (usku_id, product_title, product_desc, price,
                                            compared_price, purchasing_cost, vendor, ean, hsn, gtin, upc, isbn,
                                            net_weight_kg, dead_weight_kg,
                                            volumetric_weight_kg, brand_name)
                                            values
                                            (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                        '''

                        catalog_values = [(product.get("usku_id"), Format.natural(product.get("product_title")), Format.natural(product.get("product_desc")),
                                          product.get("price", 0.00), product.get("compared_price", 0.00), product.get("purchasing_cost", 0.00),
                                          product.get("vendor"), product.get("ean"), product.get("hsn"), product.get("gtin"),
                                          product.get("upc"), product.get("isbn"),
                                          product.get("net_weight_kg"), product.get("dead_weight_kg"), product.get("volumetric_weight_kg"),
                                          product.get("brand_name"))
                                            for product in products if products
                                          ]

                        await cursor.executemany(usku_query, usku_values)
                        await cursor.executemany(catalog_query, catalog_values)
                        await connection.commit()
                        return {"error": None}

                except Exception as e:
                    await connection.rollback()
                    print(f"error encountered while adding a bulk product\n{e}")
                    return {"error": e.args[0]}







    class Update:
        def __init__(self, parent):
            self.pool = parent.pool

        async def status_complete(self, usku_id):
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''update usku_record set status="completed"
                                where  usku_id=%s
                                '''
                        values = (usku_id,)

                        await cursor.execute(query, values)
                        return "ok"
                except Exception as e:
                    print(f"error encountered while updating the catalog status as completed\n{e}")
                    return {"error": e.args[0]}

                
        async def catalog(self, usku_id: str, listing_attributes: dict):
            pool = self.pool
            async with pool.acquire() as connection:
                await connection.begin()
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        '''Formating the attributes and values'''
                        formated_filtered_attributes = [] # this will strong something like price = %s
                        filtered_values = []  # keys in the same order as formatted attributes

                        for key in listing_attributes.keys():
                            if key == "sku_id":
                                '''Update skuID in `usku_record`'''
                                sku_query = '''UPDATE usku_record
                                    SET sku_id=%s WHERE usku_id = %s
                                    '''
                                sku_value = (listing_attributes.get('sku_id'), usku_id)
                                await cursor.execute(sku_query, sku_value)
                            else:
                                formated_filtered_attributes.append(f"{key} = %s")
                                filtered_values.append(listing_attributes.get(key) if listing_attributes.get(key) not in ['product_desc', 'product_title'] else Format.natural(listing_attributes.get(key)))

                        query = f'''
                            UPDATE catalog
                            SET
                                {",".join(formated_filtered_attributes)}
                            WHERE usku_id = %s
                        '''

                        values = [*filtered_values, usku_id]

                        await cursor.execute(query, values)

                    await connection.commit()
                    return "ok"

                except Exception as e:
                    await connection.rollback()
                    print(
                        f"error occured while updating the catalog details of "
                        f"{listing_attributes.get('usku_id')}\n{e}"
                    )
                    return {"error": e.args[0]}

    class Delete:
        def __init__(self, parent):
            self.pool = parent.pool

        async def catalog(self, usku_id):
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''delete from usku_record
                                    where usku_id=%s
                                '''
                        values = (usku_id, )

                        await cursor.execute(query, values)
                        return "ok"
                except  Exception as e:
                    print(f"error encountered while deleting the product {usku_id} from the catalog\n{e}")
                    return {"error": e.args[0]}

    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def is_sku_id_exists(self, sku_id, brand_id):
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:

                        query = '''select 1 as found, usku_id from usku_record where sku_id=%s and brand_id=%s'''
                        values = (sku_id, brand_id)

                        await cursor.execute(query, values)
                        sku = await cursor.fetchone()
                        if sku:
                            return sku
                        else:
                            return {}
                except Exception as e:
                    print(f"error occured while fetching the sku_id from the brand {brand_id}\n{e}")
                    return None


        async def is_exists_catalog(self, brand_id):
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''Select 1 from usku_record where brand_id = %s'''

                        await cursor.execute(query, (brand_id, ))
                        catalog_available = await cursor.fetchone()
                        return True if catalog_available and catalog_available.get('1') else False
                except Exception as e:
                    print(f"error occured while fetching the catalog on is_exists_catalog function\n{e}")
                    return ("error", "could not fetch the availability from the usku_record")

        async def is_usku_id_exists(self, usku_id):
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''Select 1 from usku_record where usku_id = %s'''

                        await cursor.execute(query, (usku_id, ))
                        usku = await cursor.fetchone()
                        return True if usku and usku.get('1') else False
                except Exception as e:
                    print(f"error occured while fetching the usku_record on is_usku_id_exists function\n{e}")
                    return ("error", "could not fetch the availability from the usku_record")


        async def sku_id(self, usku_id: str) -> dict[str, str|int]:
            """
            Get SKU ID of the product

            Args:
                usku_id: Universally unique SKU ID

            Returns:
                dict[Literal["status", "value", "error"], str| int]
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''
                            SELECT sku_id
                            FROM usku_record
                            WHERE usku_id = %s
                            '''
                        values = (usku_id, )
                        await cursor.execute(query, values)

                        sku = await cursor.fetchone()
                        return {'status': 'ok', "value":sku.get('sku_id') if sku else None}
                except Exception as e:
                    print(f"error occured while fetching the usku_record on is_usku_id_exists function\n{e}")
                    return {'status': 'failed', 'error': e.args[0]}


        async def catalog_product(self, usku_id: str) -> dict[Literal['status', 'error', 'value'], any]:
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''select u.sku_id, u.type_name, u.created_at, u.status,
                        c.product_title, c.product_desc, c.price, c.compared_price,
                        c.purchasing_cost, c.vendor, c.ean, c.hsn, c.gtin, c.upc, c.isbn,
                        c.net_weight_kg, c.dead_weight_kg, c.volumetric_weight_kg,
                        c.brand_name, c.tags, c.updated_at
                        from usku_record as u
                        inner join catalog as c on u.usku_id=c.usku_id
                        where u.usku_id = %s'''

                        values = (usku_id, )

                        await cursor.execute(query, values)
                        catalog = await cursor.fetchone()
                        return {'status': 'ok', 'value': catalog if catalog else {}}
                except Exception as e:
                    print(f"error occured while fetching the catalog data for {usku_id}\n{e}")
                    return {'status':'failed', "error": e.args[0]}



        async def catalog_list(self, brand_id: str, conditions: dict[str, str|int]) -> list[dict[str, str|int]] | Literal["error"]:
            """Show the list of uploaded catalog"""
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor = DictCursor) as cursor:
                        '''formatting order by input'''

                        if 'updated_at' == conditions.get('order') or not conditions.get('order'):
                            conditions['order'] = 'c.updated_at'
                        elif 'created_at' == conditions.get('order'):
                            conditions['order'] = 's.created_at'
                        else:
                            "error"

                        if conditions.get('limit') > _allow_max_records_per_page:
                            raise ValueError('Limit can not exceed max limit ', _allow_max_records_per_page)

                        items_query = f'''select CONCAT('{getenv('APP_DOMAIN')}/',url.image_url) as image_url, s.usku_id, s.sku_id,
                        c.product_title, c.compared_price, c.price, c.purchasing_cost, s.status,
                        s.type_id, s.type_name,
                        s.created_at, c.updated_at
                        from usku_record as s
                        inner join catalog as c on s.usku_id = c.usku_id
                        left join product_images img on img.usku_id = s.usku_id
                        and
                        img.image_type="main"
                        left join image_urls url on url.image_id = img.id
                        and
                        url.image_variation = "webp_card"
                        where
                        s.brand_id =  %s
                        AND (%s Is NULL OR s.type_name = %s)
                        AND (%s Is NULL OR s.status = %s)
                        ORDER BY {conditions.get('order')}
                        DESC
                        LIMIT %s OFFSET %s
                        '''

                        items_values = (brand_id, conditions.get('type_name'), conditions.get('type_name'),
                                        conditions.get('status'), conditions.get('status'),
                                        conditions.get('limit', '8'), conditions.get('offset', '0'))


                        '''fetch the page data
                        for the pagitation we need to have more data of the page'''
                        page_query = f'''SELECT count(usku_id) AS total_items
                                FROM usku_record
                                WHERE
                                brand_id =  %s
                                AND (%s Is NULL OR type_name = %s)
                                AND (%s Is NULL OR status = %s)
                                '''

                        page_value = (brand_id, conditions.get('type_name'), conditions.get('type_name'),
                                        conditions.get('status'), conditions.get('status'))


                        await cursor.execute(items_query, items_values)
                        catalog_data = await cursor.fetchall()

                        await cursor.execute(page_query, page_value)
                        page_data = await cursor.fetchone()
                        return {"catalog_data": catalog_data, "page_data": page_data}
                except Exception as e:
                    print(f"error occured while fetching the catalog lists\n{e}")
                    return "error"


        async def catalog_upload_count(self, brand_id: str) -> dict| str:
            """Show the count of uploaded products in the catalog in
            `pending`, `completed` status and `total` product upload for the brand

            Parameters:
                - brand_id (str) -> brand id

            Returns:
                On Success:
                    dict[str, int]:
                        `total`: int
                        `completed`: int
                        `pending`: int
                On failure:
                    - str: `"error"`
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor = DictCursor) as cursor:
                        query = '''
                        select CAST(COALESCE(SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), 0) AS SIGNED) AS pending,
                        CAST(COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0) AS SIGNED) AS completed,
                        count(usku_id) as total
                        from usku_record
                        where brand_id = %s
                        '''

                        await cursor.execute(query, (brand_id, ))
                        catalog_data = await cursor.fetchone()
                        return catalog_data
                except Exception as e:
                    print(f"error occured while fetching the catalog upload counts\n{e}")
                    return "error"


        async def product_category_id(self, usku_id: str) -> dict[Literal['status', 'error', 'value'], any]:
            """Get the shopify taxonomy category ID from the `usku_recrod`

            Args:
                usku_id: Universally unique Stock Keeping Unit ID

            Returns:
                {status: `Literal['ok', 'failed']`, value=`cateogry-id`}
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''SELECT type_id FROM usku_record
                            WHERE usku_id = %s'''
                        values = (usku_id, )

                        await cursor.execute(query, values)
                        id = await cursor.fetchone()
                        return  {'status': 'ok', 'value': id.get('type_id') if id else None}
                except Exception as e:
                    print(f"error occured while fetching the category ID for the product {usku_id}\n", e)
                    print_exc()
                    return {'status': 'failed', 'error': e.args[0]}


        async def uploaded_product_category(self, brand_id: str) -> dict[str, str| list[dict[str, str]]]:
            '''
            Get the list of categories of the uploaded products by the brand

            Args:
                brand_id: Unique ID for brands

            Returns:
                dict with keys `error` and `categories`(list of dicts of categories with key `category` and `id`)
            '''
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''SELECT DISTINCT type_id as id, type_name as category
                                FROM usku_record
                                WHERE brand_id = %s
                                '''
                        value = (brand_id, )
                        await cursor.execute(query, value)
                        categories = await cursor.fetchall()

                        return {"categories": categories, "error": None}
                except Exception as e:
                    print(e)
                    print_exc()
                    return {"error": e.args[0]}

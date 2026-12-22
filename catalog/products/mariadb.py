from quart import current_app
from asyncmy.cursors import DictCursor
from traceback import print_exc
from typing import Literal
from os import getenv
from dotenv import load_dotenv
from . import helper
from utils.text import Format

load_dotenv()



class Client:
    def __init__(self, cursor=None, ctx: dict | None = None):
        self.pool = ctx["pool"] if ctx is not None else current_app.pool
        self.cursor = cursor
        self.insert = self.Insert(self)
        self.fetch = self.Fetch(self)


    class Insert:
        def __init__(self, parent):
            self.pool = parent.pool
            self.cursor= parent.cursor


        async def variant(self, product_id: int, variant: dict, brand_id: str) -> dict[str, str|int]:
            """
            Relate multiple proucts for a specific variant ID

            Args:
                product_id: product ID
                variant: variant object with variant details `usku_id`, `sku_id`, `product_title`, `product_desc`, `price`, `compared_price`, `purchasing_cost`, `vendor` 

            Returns:
                dict with `status`, `value`(variant_id) and `error`
            """
            query='''
            INSERT INTO usku_record(
                usku_id,
                product_id,
                sku_id,
                brand_id, 
                product_title,
                product_desc,
                price,
                compared_price,
                purchasing_cost ,
                vendor
            )
            VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            '''
            values=(
                variant['usku_id'],
                product_id,
                variant['sku_id'],
                brand_id,
                Format(variant['product_title']).natural(),
                Format(variant['product_desc']).natural(),
                variant['price'],
                variant.get('compared_price'),
                variant.get('purchasing_cost'),
                variant['vendor'],
            )
            await self.cursor.execute(query, values)
            return variant['usku_id']



        async def variant_codes(self, usku_id: str, codes: dict):
            """
            Add product variant's identification codes

            Args:
                usku_id: Universal variant ID
                codes:  Variant ID codes
                    - ean
                    - hsn
                    - gtin
                    - isbn
            """
            query = '''
            INSERT INTO usku_codes(
                usku_id,
                ean,
                hsn,
                gtin,
                isbn
            )
            VALUES(%s, %s, %s, %s, %s, %s)
            '''
            values=(
                usku_id,
                codes.get('ean'),
                codes.get('hsn'),
                codes.get('gtin'),
                codes.get('isbn'),
            )
            await self.cursor.execute(query, values)
            return None

       


    class Fetch:
        def __init__(self, parent):
            self.pool = parent.pool

        async def product_id(self, usku_id: str) -> dict[str, str|int]:
            """
            Fetches the variant Id for the given USKU ID

            Args:
                usku_id: Universally unique SKU ID

            Returns:
                dict with status, result, and error as keys
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''
                                SELECT product_id
                                FROM product_variants
                                WHERE usku_id = %s
                                '''
                        value = (usku_id, )
                        await cursor.execute(query, value)
                        result = await cursor.fetchone()

                        variant_id = result.get('variant_id') if result else None
                        return {"status": 'ok', "value": variant_id}
                except Exception as e:
                    print(e)
                    print_exc()
                    return {"error": e.args[0], 'status': 'failed'}


        async def count_variants(self, usku_id: str) -> dict[str, str|int]:
            """
            Returns the count of the variants of the product

            Args:
                usku_id: Universally unique SKU ID

            Returns:
                dict with status, result, and error as keys
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = '''
                                SELECT COUNT(usku_id) as count
                                FROM product_variants
                                WHERE product_id = (SELECT product_id
                                    FROM product_variants
                                    WHERE usku_id = %s)
                                '''
                        value = (usku_id, )
                        await cursor.execute(query, value)
                        count = await cursor.fetchone()

                        return {"status": 'ok', "value": count.get('count') if count else None}
                except Exception as e:
                    print(e)
                    print_exc()
                    return {"error": e.args[0], 'status': 'failed'}


        async def variants(self, usku_id: str) -> dict[Literal['status', 'error', 'value'], any]:
            """
            Returns the listing information for all the variants
            """
            pool = self.pool
            async with pool.acquire() as connection:
                try:
                    async with connection.cursor(cursor=DictCursor) as cursor:
                        query = f'''SELECT CONCAT('{getenv('APP_DOMAIN')}/',image_urls.image_url) as main_image,
                        u.usku_id, u.sku_id, u.created_at, u.status, c.price
                        FROM
                            product_variants as variants
                        INNER JOIN
                            usku_record as u
                            ON u.usku_id = variants.usku_id
                        INNER JOIN
                            catalog as c on u.usku_id=c.usku_id
                        LEFT JOIN
                            product_images AS images
                            ON images.usku_id=u.usku_id
                            AND images.image_type = 'main'
                        LEFT JOIN
                            image_urls
                            ON image_urls.image_id = images.id
                            AND image_urls.image_variation='low_resol_webp'
                        where variants.product_id = (SELECT product_id FROM product_variants WHERE usku_id = %s)'''

                        value = (usku_id, )
                        await cursor.execute(query, value)
                        result = await cursor.fetchall()

                        return {"status": 'ok', "value": result}
                except Exception as e:
                    print(e)
                    print_exc()
                    return {"error": e.args[0], 'status': 'failed'}

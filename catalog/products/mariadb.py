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
        """
        Initialize SQL query client and pass cursor to execute sql query
        """
        self.cursor=cursor
        self.insert = self.Insert(self)
        self.update = self.Update(self)
        self.delete = self.Delete(self)
        self.fetch = self.Fetch(self)



    class Insert:
        def __init__(self, parent):
            self.cursor = parent.cursor

        async def product(self, product: dict, type_id: str, type_name, brand_id: str) -> int:
            """
            Add new product and get product_id

            Returns:
                product_id: int
            """
            query = '''
                INSERT INTO
                    catalog_products(
                        product_title,
                        product_desc,
                        brand_id,
                        brand_name,
                        type_id,
                        type_name
                    )
                VALUES(%s, %s, %s, %s, %s, %s)
                '''
            values=(
                Format(product['product_title']).natural(),
                Format(product['product_desc']).natural(),
                brand_id,
                Format(product.get('brand_name')).natural(),
                type_id,
                type_name
            )
            await self.cursor.execute(query, values)
            return self.cursor.lastrowid
       


    class Update:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def product(self, 
                          product_id: int,
                          product: dict[Literal[
                                        'product_title',
                                        'product_desc',
                                        'brand_name'
                                        ]
                                    ]) -> None: 
            '''Update product listing information'''
            attr_fields = []
            attr_values = []
            for field in product.keys():
                attr_fields.append(f"{field} = %s")
                attr_values.append(Format(product.get(field)).natural())

            query = f'''
                UPDATE
                    catalog_products
                SET
                    {(',').join(attr_fields)}
                WHERE 
                    product_id = %s
            '''
            attr_values.append(product_id)
            await self.cursor.execute(query, attr_values)
            return None


        async def status(self, product_id: int, status: Literal['Active', 'Inactive']) -> None:
            query = '''
                UPDATE
                    catalog_products     
                SET
                    status = %s
                WHERE 
                    status != %s 
                    AND 
                    product_id = %s
            '''
            values = (status, status, product_id)
            await self.cursor.execute(query, values)
            return None



    class Delete:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def product(self, product_id: int) -> None:
            query = '''
                DELETE FROM 
                    catalog_products
                WHERE 
                    product_id = %s
            '''
            values = (product_id, )
            await self.cursor.execute(query, values)
            return None



    class Fetch:
        def __init__(self, parent):
            self.cursor = parent.cursor


        async def exists_catalog(self, brand_id):
            query = '''Select 1 from usku_record where brand_id = %s'''
        
            await self.cursor.execute(query, (brand_id, ))
            catalog_available = await self.cursor.fetchone()
            return True if catalog_available and catalog_available.get('1') else False
            
                        
        async def variants_count(self, product_id: int) -> int:
            """
            Returns the count of the variants of the product

            Returns:
                Number of variants (int)
            """
            query = '''
                    SELECT COUNT(usku_id) as count
                    FROM usku_record
                    WHERE product_id = %s
                    '''
            value = (product_id, )
            await self.cursor.execute(query, value)
            count = await self.cursor.fetchone()
            return count.get('count')


        async def variants(self, product_id: int) -> list[dict[str, any]]:
            """
            Returns the listing information for all the variants
            """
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
                where variants.product_id = (SELECT product_id FROM product_variants WHERE usku_id = %s)
            '''
            value = (product_id, )
            await self.cursor.execute(query, value)
            result = await self.cursor.fetchall()
            return result


        async def uploaded_variant_category(self, brand_id: str) -> dict[str, str| list[dict[str, str]]]:
            '''
            Get the list of categories of the uploaded variants by the brand
            '''
            query = '''
                SELECT 
                    DISTINCT type_id as id, 
                    type_name as category
                FROM catalog_products
                WHERE brand_id = %s
            '''
            value = (brand_id, )
            await self.cursor.execute(query, value)
            categories = await self.cursor.fetchall()
            return {"categories": categories, "error": None}